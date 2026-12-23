namespace Shared.Contracts;

/// <summary>
/// Tên 2 hàng đợi RabbitMQ dùng chung giữa các service.
/// </summary>
public static class QueueNames
{
    public const string Grade = "submission.grade";
    public const string Graded = "submission.graded";
}

/// <summary>
/// Các trạng thái xử lý của một bài nộp.
/// </summary>
public static class SubmissionStatuses
{
    public const string Submitted = "Submitted";
    public const string Grading = "Grading";
    public const string Graded = "Graded";
}

// ===== DTO cho REST API =====

/// <summary>
/// Dữ liệu client gửi lên trong body của POST /assignments/{id}/submissions.
/// </summary>
public record CreateSubmissionRequest(string StudentId, string Content);

/// <summary>
/// Thông tin bài tập trả về cho sinh viên (không trả ExpectedKeywords).
/// </summary>
public record AssignmentDto(
    int Id,
    string Title,
    string Description,
    DateTime CreatedAt);

/// <summary>
/// Thông tin chi tiết một bài nộp và kết quả chấm trả về cho client.
/// </summary>
public record SubmissionDto(
    Guid Id,
    int AssignmentId,
    string StudentId,
    string Content,
    DateTime SubmittedAt,
    string Status,
    double? Score,
    string? Feedback,
    DateTime? GradedAt);

// ===== Event truyền qua RabbitMQ =====

/// <summary>
/// Sự kiện SubmissionApi gửi vào queue submission.grade khi có bài nộp mới.
/// </summary>
public record SubmissionSubmittedEvent(
    Guid SubmissionId,
    int AssignmentId,
    string StudentId,
    DateTime SubmittedAt);

/// <summary>
/// Sự kiện GradingWorker gửi vào queue submission.graded sau khi chấm xong.
/// </summary>
public record SubmissionGradedEvent(
    Guid SubmissionId,
    int AssignmentId,
    string StudentId,
    double Score,
    string Feedback,
    string Status,
    DateTime GradedAt);
