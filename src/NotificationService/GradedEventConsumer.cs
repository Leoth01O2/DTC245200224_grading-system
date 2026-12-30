using System.Text.Json;
using Microsoft.AspNetCore.SignalR;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Shared.Contracts;

namespace NotificationService;

/// <summary>
/// Dịch vụ nền đọc sự kiện SubmissionGradedEvent từ queue submission.graded
/// và đẩy thông báo thời gian thực tới client qua SignalR Hub.
/// NotificationService không truy cập database.
/// </summary>
public sealed class GradedEventConsumer(
    IHubContext<NotificationHub> hubContext,
    IConfiguration configuration,
    ILogger<GradedEventConsumer> logger) : BackgroundService
{
    public const string ClientMethodName = "SubmissionGraded";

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

                await channel.QueueDeclareAsync(
                    queue: QueueNames.Graded,
                    durable: true,
                    exclusive: false,
                    autoDelete: false,
                    arguments: null,
                    cancellationToken: stoppingToken);

                // Xử lý tuần tự từng sự kiện (prefetchCount = 1) nên không cần lock ở consumer.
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

                // Tắt autoAck để chỉ xác nhận sau khi đã đẩy thông báo SignalR thành công.
                await channel.BasicConsumeAsync(
                    queue: QueueNames.Graded,
                    autoAck: false,
                    consumer: consumer,
                    cancellationToken: stoppingToken);

                logger.LogInformation(
                    "NotificationService đã kết nối RabbitMQ tại {Host}:{Port} và đang lắng nghe queue {QueueName}.",
                    factory.HostName, factory.Port, QueueNames.Graded);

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
            var gradedEvent = JsonSerializer.Deserialize<SubmissionGradedEvent>(ea.Body.ToArray());
            if (gradedEvent is null)
            {
                logger.LogWarning("Nhận được message rỗng hoặc sai định dạng, bỏ qua.");
                await channel.BasicAckAsync(ea.DeliveryTag, multiple: false, cancellationToken: stoppingToken);
                return;
            }

            var studentGroup = gradedEvent.StudentId.Trim();

            // Gửi sự kiện realtime tới đúng nhóm sinh viên đang kết nối qua SignalR.
            // Nếu sinh viên đang offline, lời gọi vẫn thành công và kết quả đã có sẵn trong PostgreSQL.
            await hubContext.Clients
                .Group(studentGroup)
                .SendAsync(ClientMethodName, gradedEvent, stoppingToken);

            logger.LogInformation(
                "Đã đẩy thông báo SignalR ({MethodName}) cho sinh viên {StudentId}, bài nộp {SubmissionId}, điểm {Score}/10.",
                ClientMethodName, studentGroup, gradedEvent.SubmissionId, gradedEvent.Score);

            await channel.BasicAckAsync(ea.DeliveryTag, multiple: false, cancellationToken: stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Service đang dừng, không Ack để RabbitMQ giữ lại message.
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Lỗi khi đẩy thông báo từ queue {QueueName}.", QueueNames.Graded);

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
}
