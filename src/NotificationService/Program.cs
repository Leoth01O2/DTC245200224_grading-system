using NotificationService;

var builder = WebApplication.CreateBuilder(args);

// Đăng ký SignalR và dịch vụ nền lắng nghe sự kiện chấm xong từ RabbitMQ.
builder.Services.AddSignalR();
builder.Services.AddHostedService<GradedEventConsumer>();

var app = builder.Build();

// Điểm cuối SignalR Hub để StudentClient kết nối thời gian thực.
app.MapHub<NotificationHub>("/hubs/notifications");

app.Run();
