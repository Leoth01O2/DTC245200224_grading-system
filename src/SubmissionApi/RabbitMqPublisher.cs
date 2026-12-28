using System.Text.Json;
using RabbitMQ.Client;
using Shared.Contracts;

namespace SubmissionApi;

/// <summary>
/// Lớp gửi sự kiện SubmissionSubmittedEvent vào hàng đợi RabbitMQ (submission.grade).
/// </summary>
public sealed class RabbitMqPublisher : IAsyncDisposable
{
    private readonly ConnectionFactory _factory;
    private readonly ILogger<RabbitMqPublisher> _logger;

    // Dùng SemaphoreSlim(1, 1) để đồng bộ khi nhiều HTTP request dùng chung 1 IChannel.
    // Lý do dùng SemaphoreSlim thay vì lock thường: thao tác publish dùng async/await.
    // Nếu không khóa, hai luồng có thể ghi chồng dữ liệu lên cùng 1 channel RabbitMQ.
    private readonly SemaphoreSlim _publishLock = new(1, 1);

    private IConnection? _connection;
    private IChannel? _channel;

    public RabbitMqPublisher(IConfiguration configuration, ILogger<RabbitMqPublisher> logger)
    {
        _logger = logger;
        _factory = new ConnectionFactory
        {
            HostName = configuration["RabbitMq:Host"] ?? "localhost",
            Port = int.TryParse(configuration["RabbitMq:Port"], out var port) ? port : 5672,
            UserName = configuration["RabbitMq:Username"] ?? "guest",
            Password = configuration["RabbitMq:Password"] ?? "guest"
        };
    }

    /// <summary>
    /// Kết nối thử tới RabbitMQ khi service khởi động (retry cơ bản nếu container chưa sẵn sàng).
    /// </summary>
    public async Task InitializeAsync(CancellationToken cancellationToken = default)
    {
        const int maxAttempts = 10;

        for (var attempt = 1; attempt <= maxAttempts; attempt++)
        {
            try
            {
                await _publishLock.WaitAsync(cancellationToken);
                try
                {
                    await EnsureConnectedUnlockedAsync(cancellationToken);
                    return;
                }
                finally
                {
                    _publishLock.Release();
                }
            }
            catch (Exception ex) when (attempt < maxAttempts)
            {
                _logger.LogWarning(
                    ex,
                    "Chưa kết nối được RabbitMQ (lần {Attempt}/{MaxAttempts}), thử lại sau 2 giây...",
                    attempt, maxAttempts);
                await Task.Delay(TimeSpan.FromSeconds(2), cancellationToken);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(
                    ex,
                    "Chưa thể kết nối RabbitMQ lúc khởi động; service vẫn chạy và sẽ tự kết nối lại khi có bài nộp.");
                return;
            }
        }
    }

    /// <summary>
    /// Gửi sự kiện có bài nộp mới vào queue durable submission.grade.
    /// </summary>
    public async Task PublishSubmissionSubmittedAsync(
        SubmissionSubmittedEvent message,
        CancellationToken cancellationToken = default)
    {
        var body = JsonSerializer.SerializeToUtf8Bytes(message);
        var properties = new BasicProperties
        {
            Persistent = true,
            ContentType = "application/json"
        };

        await _publishLock.WaitAsync(cancellationToken);
        try
        {
            await EnsureConnectedUnlockedAsync(cancellationToken);

            await _channel!.BasicPublishAsync(
                exchange: string.Empty,
                routingKey: QueueNames.Grade,
                mandatory: false,
                basicProperties: properties,
                body: body,
                cancellationToken: cancellationToken);

            _logger.LogInformation(
                "Đã gửi SubmissionSubmittedEvent vào queue {QueueName} cho bài nộp {SubmissionId}.",
                QueueNames.Grade, message.SubmissionId);
        }
        finally
        {
            _publishLock.Release();
        }
    }

    // Chỉ gọi hàm này khi đã giữ _publishLock.
    private async Task EnsureConnectedUnlockedAsync(CancellationToken cancellationToken)
    {
        if (_connection is { IsOpen: true } && _channel is { IsOpen: true })
        {
            return;
        }

        await CloseUnlockedAsync();

        _connection = await _factory.CreateConnectionAsync(cancellationToken);
        _channel = await _connection.CreateChannelAsync(cancellationToken: cancellationToken);

        await _channel.QueueDeclareAsync(
            queue: QueueNames.Grade,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: null,
            cancellationToken: cancellationToken);

        _logger.LogInformation(
            "Đã kết nối RabbitMQ tại {Host}:{Port} và khai báo queue {QueueName}.",
            _factory.HostName, _factory.Port, QueueNames.Grade);
    }

    private async Task CloseUnlockedAsync()
    {
        if (_channel is not null)
        {
            await _channel.DisposeAsync();
            _channel = null;
        }

        if (_connection is not null)
        {
            await _connection.DisposeAsync();
            _connection = null;
        }
    }

    public async ValueTask DisposeAsync()
    {
        await _publishLock.WaitAsync();
        try
        {
            await CloseUnlockedAsync();
        }
        finally
        {
            _publishLock.Release();
        }

        _publishLock.Dispose();
    }
}
