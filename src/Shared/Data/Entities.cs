using Shared.Contracts;

namespace Shared.Data;

/// <summary>
/// Bảng bài tập (assignments) trong PostgreSQL.
/// </summary>
public class Assignment
{
    public int Id { get; set; }
    public string Title { get; set; } = string.Empty;
    public string Description { get; set; } = string.Empty;

    /// <summary>
    /// Danh sách từ khóa mẫu phân tách bằng dấu phẩy, dùng cho chấm tự động giả lập.
    /// </summary>
    public string ExpectedKeywords { get; set; } = string.Empty;

    public DateTime CreatedAt { get; set; } = DateTime.UtcNow;
}

/// <summary>
/// Bảng bài nộp (submissions) trong PostgreSQL.
/// Mỗi lần nộp tạo 1 bản ghi mới độc lập với Guid riêng.
/// </summary>
public class Submission
{
    public Guid Id { get; set; } = Guid.NewGuid();
    public int AssignmentId { get; set; }
    public string StudentId { get; set; } = string.Empty;
    public string Content { get; set; } = string.Empty;
    public DateTime SubmittedAt { get; set; } = DateTime.UtcNow;
    public string Status { get; set; } = SubmissionStatuses.Submitted;
    public double? Score { get; set; }
    public string? Feedback { get; set; }
    public DateTime? GradedAt { get; set; }

    public Assignment? Assignment { get; set; }
}
