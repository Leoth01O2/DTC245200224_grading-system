using Microsoft.EntityFrameworkCore;
using Shared.Contracts;
using Shared.Data;
using SubmissionApi;

var builder = WebApplication.CreateBuilder(args);

// Đọc chuỗi kết nối PostgreSQL từ cấu hình (appsettings.json hoặc biến môi trường ConnectionStrings__Default).
var connectionString = builder.Configuration.GetConnectionString("Default")
    ?? throw new InvalidOperationException("Chưa cấu hình ConnectionStrings:Default.");

builder.Services.AddDbContext<AppDbContext>(options =>
    options.UseNpgsql(connectionString));

// Đăng ký Singleton vì RabbitMqPublisher dùng chung 1 IConnection/IChannel
// và đã có SemaphoreSlim(1, 1) bảo vệ khi nhiều HTTP request cùng publish.
builder.Services.AddSingleton<RabbitMqPublisher>();

var app = builder.Build();

// Tự tạo bảng (EnsureCreated), seed 3 bài tập mẫu và thử kết nối RabbitMQ khi khởi động.
await EnsureDatabaseAndSeedAsync(app);
await app.Services.GetRequiredService<RabbitMqPublisher>().InitializeAsync();

// Đúng 4 REST endpoint tối thiểu theo Đề tài 15.
app.MapGet("/assignments", GetAssignmentsAsync);
app.MapPost("/assignments/{id:int}/submissions", CreateSubmissionAsync);
app.MapGet("/submissions/{id:guid}", GetSubmissionByIdAsync);
app.MapGet("/students/{studentId}/submissions", GetStudentSubmissionsAsync);

app.Run();

// ===== Các hàm xử lý endpoint (viết tách rời, dễ đọc khi vấn đáp) =====

// GET /assignments -> trả về danh sách bài tập (không lộ ExpectedKeywords).
// Không cần lock vì đây là thao tác chỉ đọc.
static async Task<IResult> GetAssignmentsAsync(AppDbContext db)
{
    var assignments = await db.Assignments
        .AsNoTracking()
        .OrderBy(a => a.Id)
        .Select(a => new AssignmentDto(a.Id, a.Title, a.Description, a.CreatedAt))
        .ToListAsync();

    return Results.Ok(assignments);
}

// POST /assignments/{id}/submissions -> lưu bài nộp với trạng thái Submitted và trả 202 Accepted.
// Không cần lock vì mỗi lần nộp tạo 1 dòng Submission mới độc lập với Guid riêng,
// không đụng chung biến đếm như bài toán bán vé hay trừ tồn kho.
static async Task<IResult> CreateSubmissionAsync(
    int id,
    CreateSubmissionRequest request,
    AppDbContext db,
    RabbitMqPublisher publisher,
    ILogger<Program> logger)
{
    if (string.IsNullOrWhiteSpace(request.StudentId) || string.IsNullOrWhiteSpace(request.Content))
    {
        return Results.BadRequest(new { message = "StudentId và Content không được để trống." });
    }

    var normalizedStudentId = request.StudentId.Trim();
    var normalizedContent = request.Content.Trim();

    if (normalizedStudentId.Length > 50)
    {
        return Results.BadRequest(new { message = "StudentId tối đa 50 ký tự." });
    }

    var assignmentExists = await db.Assignments.AnyAsync(a => a.Id == id);
    if (!assignmentExists)
    {
        return Results.NotFound(new { message = $"Không tìm thấy bài tập có id = {id}." });
    }

    var submission = new Submission
    {
        Id = Guid.NewGuid(),
        AssignmentId = id,
        StudentId = normalizedStudentId,
        Content = normalizedContent,
        SubmittedAt = DateTime.UtcNow,
        Status = SubmissionStatuses.Submitted
    };

    db.Submissions.Add(submission);
    await db.SaveChangesAsync();

    var submittedEvent = new SubmissionSubmittedEvent(
        submission.Id,
        submission.AssignmentId,
        submission.StudentId,
        submission.SubmittedAt);

    try
    {
        await publisher.PublishSubmissionSubmittedAsync(submittedEvent);
    }
    catch (Exception ex)
    {
        logger.LogError(
            ex,
            "Không thể gửi bài nộp {SubmissionId} vào RabbitMQ; hoàn tác bản ghi vừa lưu.",
            submission.Id);

        db.Submissions.Remove(submission);
        await db.SaveChangesAsync();

        return Results.Json(
            new { message = "Hàng đợi chấm bài tạm thời chưa sẵn sàng, vui lòng thử lại sau." },
            statusCode: StatusCodes.Status503ServiceUnavailable);
    }

    logger.LogInformation(
        "Đã lưu bài nộp {SubmissionId} cho bài tập {AssignmentId} của sinh viên {StudentId}.",
        submission.Id, submission.AssignmentId, submission.StudentId);

    return Results.Accepted($"/submissions/{submission.Id}", ToDto(submission));
}

// GET /submissions/{id} -> xem chi tiết và kết quả 1 bài nộp.
// Không cần lock vì đây là thao tác chỉ đọc.
static async Task<IResult> GetSubmissionByIdAsync(Guid id, AppDbContext db)
{
    var submission = await db.Submissions
        .AsNoTracking()
        .FirstOrDefaultAsync(s => s.Id == id);

    if (submission is null)
    {
        return Results.NotFound(new { message = $"Không tìm thấy bài nộp có id = {id}." });
    }

    return Results.Ok(ToDto(submission));
}

// GET /students/{studentId}/submissions -> xem danh sách bài nộp của 1 sinh viên.
// Không cần lock vì đây là thao tác chỉ đọc.
static async Task<IResult> GetStudentSubmissionsAsync(string studentId, AppDbContext db)
{
    var normalizedStudentId = studentId.Trim();

    var submissions = await db.Submissions
        .AsNoTracking()
        .Where(s => s.StudentId == normalizedStudentId)
        .OrderByDescending(s => s.SubmittedAt)
        .Select(s => new SubmissionDto(
            s.Id,
            s.AssignmentId,
            s.StudentId,
            s.Content,
            s.SubmittedAt,
            s.Status,
            s.Score,
            s.Feedback,
            s.GradedAt))
        .ToListAsync();

    return Results.Ok(submissions);
}

// ===== Hàm hỗ trợ =====

static SubmissionDto ToDto(Submission s) => new(
    s.Id,
    s.AssignmentId,
    s.StudentId,
    s.Content,
    s.SubmittedAt,
    s.Status,
    s.Score,
    s.Feedback,
    s.GradedAt);

// Chờ PostgreSQL sẵn sàng (retry cơ bản khi khởi động container), tạo bảng và seed 3 bài tập mẫu.
static async Task EnsureDatabaseAndSeedAsync(WebApplication app)
{
    const int maxAttempts = 15;
    var logger = app.Services.GetRequiredService<ILoggerFactory>().CreateLogger("SubmissionApi.Startup");

    for (var attempt = 1; attempt <= maxAttempts; attempt++)
    {
        try
        {
            using var scope = app.Services.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();

            await db.Database.EnsureCreatedAsync();

            if (!await db.Assignments.AnyAsync())
            {
                db.Assignments.AddRange(
                    new Assignment
                    {
                        Title = "Bài 1: RESTful API cơ bản",
                        Description = "Giải thích ngắn gọn cách client gọi REST API và trao đổi dữ liệu JSON qua HTTP (gợi ý: GET, POST, JSON, HTTP).",
                        ExpectedKeywords = "GET,POST,JSON,HTTP",
                        CreatedAt = DateTime.UtcNow
                    },
                    new Assignment
                    {
                        Title = "Bài 2: Giao tiếp thời gian thực với SignalR",
                        Description = "Trình bày cách SignalR đẩy dữ liệu realtime từ server về client (gợi ý: Hub, WebSocket, Realtime, Group).",
                        ExpectedKeywords = "Hub,WebSocket,Realtime,Group",
                        CreatedAt = DateTime.UtcNow
                    },
                    new Assignment
                    {
                        Title = "Bài 3: Hàng đợi thông điệp RabbitMQ",
                        Description = "Mô tả luồng gửi và nhận message bất đồng bộ qua RabbitMQ (gợi ý: Queue, Producer, Consumer, Ack).",
                        ExpectedKeywords = "Queue,Producer,Consumer,Ack",
                        CreatedAt = DateTime.UtcNow
                    });

                await db.SaveChangesAsync();
                logger.LogInformation("Đã seed 3 bài tập mẫu vào PostgreSQL.");
            }

            logger.LogInformation("Cơ sở dữ liệu PostgreSQL đã sẵn sàng.");
            return;
        }
        catch (Exception ex) when (attempt < maxAttempts)
        {
            logger.LogWarning(
                ex,
                "Chưa kết nối được PostgreSQL (lần {Attempt}/{MaxAttempts}), thử lại sau 2 giây...",
                attempt, maxAttempts);
            await Task.Delay(TimeSpan.FromSeconds(2));
        }
    }
}
