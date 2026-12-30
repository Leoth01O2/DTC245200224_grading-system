using Microsoft.AspNetCore.SignalR;

namespace NotificationService;

/// <summary>
/// SignalR Hub (/hubs/notifications) quản lý kết nối realtime từ StudentClient.
/// Mỗi sinh viên tham gia một Group theo studentId để chỉ nhận kết quả của chính mình.
/// </summary>
public sealed class NotificationHub(ILogger<NotificationHub> logger) : Hub
{
    public async Task JoinStudentGroup(string studentId)
    {
        if (string.IsNullOrWhiteSpace(studentId))
        {
            return;
        }

        var normalizedId = studentId.Trim();
        await Groups.AddToGroupAsync(Context.ConnectionId, normalizedId);

        logger.LogInformation(
            "Kết nối {ConnectionId} đã tham gia nhóm thông báo của sinh viên {StudentId}.",
            Context.ConnectionId, normalizedId);
    }

    public override Task OnDisconnectedAsync(Exception? exception)
    {
        logger.LogInformation("Kết nối SignalR {ConnectionId} đã ngắt.", Context.ConnectionId);
        return base.OnDisconnectedAsync(exception);
    }
}
