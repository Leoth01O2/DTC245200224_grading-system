using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Shared.Contracts;
using Shared.Data;

namespace GradingWorker;

/// <summary>
/// Dịch vụ nền đọc bài nộp từ queue submission.grade, chấm giả lập theo từ khóa,
/// lưu kết quả vào PostgreSQL và gửi sự kiện sang queue submission.graded.
/// </summary>
public sealed class Worker(
    IServiceScopeFactory scopeFactory,
    IConfiguration configuration,
    ILogger<Worker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var factory = new ConnectionFactory
        {
            HostName = configuration["RabbitMq:Host"] ?? "localhost",
            Port = int.TryParse(configuration["RabbitMq:Port"], out var port) ? port : 5672,
            UserName = configuration["RabbitMq:Username"] ?? "guest",
            Password = configuration["RabbitMq:Password"] ?? "guest"
        };

        // Vòng lặp kết nối lại cơ bản khi RabbitMQ chưa sẵn sàng lúc khởi động hoặc vừa khởi động lại.
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await using var connection = await factory.CreateConnectionAsync(stoppingToken);
                await using var channel = await connection.CreateChannelAsync(cancellationToken: stoppingToken);

                // Đảm bảo cả 2 queue bền vững đều tồn tại.
                await channel.QueueDeclareAsync(
                    queue: QueueNames.Grade,
                    durable: true,
                    exclusive: false,
                    autoDelete: false,
                    arguments: null,
                    cancellationToken: stoppingToken);

                await channel.QueueDeclareAsync(
                    queue: QueueNames.Graded,
                    durable: true,
                    exclusive: false,
                    autoDelete: false,
                    arguments: null,
                    cancellationToken: stoppingToken);

                // Xử lý từng bài một (prefetchCount = 1) nên các thao tác trên cùng IChannel
                // chạy tuần tự, không cần lock hay SemaphoreSlim ở GradingWorker.
                await channel.BasicQosAsync(
                    prefetchSize: 0,
                    prefetchCount: 1,
                    global: false,
                    cancellationToken: stoppingToken);

                var connectionLost = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                connection.ConnectionShutdownAsync += (_, _) =>
                {
                    connectionLost.TrySetResult();
                    return Task.CompletedTask;
                };

                var consumer = new AsyncEventingBasicConsumer(channel);
                consumer.ReceivedAsync += async (_, ea) =>
                {
                    await HandleMessageAsync(ea, channel, stoppingToken);
                };

                // Tắt autoAck để chỉ xác nhận (BasicAck) sau khi đã lưu DB và gửi sự kiện chấm xong.
                await channel.BasicConsumeAsync(
                    queue: QueueNames.Grade,
                    autoAck: false,
                    consumer: consumer,
                    cancellationToken: stoppingToken);

                logger.LogInformation(
                    "GradingWorker đã kết nối RabbitMQ tại {Host}:{Port} và đang lắng nghe queue {QueueName}.",
                    factory.HostName, factory.Port, QueueNames.Grade);

                // Chờ cho tới khi dịch vụ dừng hoặc mất kết nối RabbitMQ.
                var stopTask = Task.Delay(Timeout.Infinite, stoppingToken);
                await Task.WhenAny(connectionLost.Task, stopTask);

                if (!stoppingToken.IsCancellationRequested)
                {
                    logger.LogWarning("Mất kết nối RabbitMQ, thử kết nối lại sau 2 giây...");
                    await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogWarning(
                    ex,
                    "Chưa kết nối được RabbitMQ tại {Host}:{Port}, thử lại sau 2 giây...",
                    factory.HostName, factory.Port);
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
        }
    }

    private async Task HandleMessageAsync(
        BasicDeliverEventArgs ea,
        IChannel channel,
        CancellationToken stoppingToken)
    {
        try
        {
            var submittedEvent = JsonSerializer.Deserialize<SubmissionSubmittedEvent>(ea.Body.ToArray());
            if (submittedEvent is null)
            {
                logger.LogWarning("Nhận được message rỗng hoặc sai định dạng, bỏ qua.");
                await channel.BasicAckAsync(ea.DeliveryTag, multiple: false, cancellationToken: stoppingToken);
                return;
            }

            await ProcessSubmissionAsync(submittedEvent, channel, stoppingToken);

            // Chỉ gửi Ack sau khi chấm xong, lưu DB và phát sự kiện submission.graded thành công.
            await channel.BasicAckAsync(ea.DeliveryTag, multiple: false, cancellationToken: stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Service đang dừng, không Ack để RabbitMQ giữ lại message cho lần chạy sau.
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Lỗi khi xử lý message từ queue {QueueName}.", QueueNames.Grade);

            // Trả message về queue để không bị mất bài nộp khi DB tạm thời gặp lỗi.
            try
            {
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
                await channel.BasicNackAsync(
                    ea.DeliveryTag,
                    multiple: false,
                    requeue: true,
                    cancellationToken: stoppingToken);
            }
            catch (Exception nackEx)
            {
                logger.LogWarning(nackEx, "Không thể gửi BasicNack (channel có thể đã đóng).");
            }
        }
    }

    // Chấm từng bài nộp độc lập theo Guid riêng, không dùng chung biến đếm nên không cần lock.
    private async Task ProcessSubmissionAsync(
        SubmissionSubmittedEvent message,
        IChannel channel,
        CancellationToken cancellationToken)
    {
        // Worker là Singleton còn AppDbContext là Scoped nên cần tạo scope riêng cho mỗi message.
        using var scope = scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();

        var submission = await db.Submissions
            .Include(s => s.Assignment)
            .FirstOrDefaultAsync(s => s.Id == message.SubmissionId, cancellationToken);

        if (submission is null || submission.Assignment is null)
        {
            logger.LogWarning("Không tìm thấy bài nộp {SubmissionId} trong PostgreSQL.", message.SubmissionId);
            return;
        }

        submission.Status = SubmissionStatuses.Grading;
        await db.SaveChangesAsync(cancellationToken);

        logger.LogInformation("Bắt đầu chấm bài nộp {SubmissionId}...", submission.Id);

        // Chờ giả lập ~2 giây để khi demo thấy rõ trạng thái Submitted -> Grading -> Graded.
        await Task.Delay(TimeSpan.FromSeconds(2), cancellationToken);

        var (score, feedback) = GradeByKeywords(submission.Content, submission.Assignment.ExpectedKeywords);
        var gradedAt = DateTime.UtcNow;

        submission.Score = score;
        submission.Feedback = feedback;
        submission.Status = SubmissionStatuses.Graded;
        submission.GradedAt = gradedAt;
        await db.SaveChangesAsync(cancellationToken);

        var gradedEvent = new SubmissionGradedEvent(
            submission.Id,
            submission.AssignmentId,
            submission.StudentId,
            score,
            feedback,
            submission.Status,
            gradedAt);

        var body = JsonSerializer.SerializeToUtf8Bytes(gradedEvent);
        var properties = new BasicProperties
        {
            Persistent = true,
            ContentType = "application/json"
        };

        await channel.BasicPublishAsync(
            exchange: string.Empty,
            routingKey: QueueNames.Graded,
            mandatory: false,
            basicProperties: properties,
            body: body,
            cancellationToken: cancellationToken);

        logger.LogInformation(
            "Đã chấm xong bài nộp {SubmissionId} của sinh viên {StudentId}: {Score}/10.",
            submission.Id, submission.StudentId, score);
    }

    // Logic chấm giả lập: so khớp từ khóa không phân biệt hoa/thường để tính điểm 0-10.
    private static (double Score, string Feedback) GradeByKeywords(string content, string expectedKeywords)
    {
        var keywords = expectedKeywords
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

        if (keywords.Length == 0)
        {
            return (10.0, "Không có từ khóa mẫu; mặc định 10/10.");
        }

        var matched = new List<string>();
        var missing = new List<string>();

        foreach (var keyword in keywords)
        {
            if (content.Contains(keyword, StringComparison.OrdinalIgnoreCase))
            {
                matched.Add(keyword);
            }
            else
            {
                missing.Add(keyword);
            }
        }

        var score = Math.Round((double)matched.Count / keywords.Length * 10, 1);

        var feedback = missing.Count == 0
            ? $"Đạt đủ {matched.Count}/{keywords.Length} từ khóa: {string.Join(", ", matched)}."
            : $"Đạt {matched.Count}/{keywords.Length} từ khóa. Đã có: {(matched.Count == 0 ? "không có" : string.Join(", ", matched))}. Thiếu: {string.Join(", ", missing)}.";

        return (score, feedback);
    }
}
