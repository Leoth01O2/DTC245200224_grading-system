using System.Net;
using System.Net.Http.Json;
using System.Text;
using Microsoft.AspNetCore.SignalR.Client;
using Microsoft.Extensions.Configuration;
using Shared.Contracts;

Console.InputEncoding = Encoding.UTF8;
Console.OutputEncoding = Encoding.UTF8;

// Đọc URL dịch vụ từ appsettings.json (tách cấu hình khỏi mã nguồn).
var configuration = new ConfigurationBuilder()
    .SetBasePath(AppContext.BaseDirectory)
    .AddJsonFile("appsettings.json", optional: true)
    .Build();

var apiBaseUrl = configuration["ApiBaseUrl"] ?? "http://localhost:5001";
var hubUrl = configuration["NotificationHubUrl"] ?? "http://localhost:5002/hubs/notifications";

Console.Write("Nhập mã sinh viên (mặc định SV001): ");
var studentId = Console.ReadLine()?.Trim();
if (string.IsNullOrEmpty(studentId))
{
    studentId = "SV001";
}

// HttpClient thuần để gửi các REST request tới SubmissionApi.
using var http = new HttpClient { BaseAddress = new Uri(apiBaseUrl) };

// Kết nối SignalR chạy nền tới NotificationService để nhận điểm thời gian thực.
await using var hubConnection = new HubConnectionBuilder()
    .WithUrl(hubUrl)
    .WithAutomaticReconnect()
    .Build();

hubConnection.On<SubmissionGradedEvent>("SubmissionGraded", result =>
{
    Console.WriteLine();
    Console.WriteLine("================================================");
    Console.WriteLine($"[SIGNALR] Đã chấm xong bài nộp: {result.SubmissionId}");
    Console.WriteLine($"          Bài tập: {result.AssignmentId} | Trạng thái: {result.Status} | Điểm: {result.Score}/10");
    Console.WriteLine($"          Nhận xét: {result.Feedback}");
    Console.WriteLine($"          Chấm lúc: {result.GradedAt.ToLocalTime():HH:mm:ss dd/MM/yyyy}");
    Console.WriteLine("================================================");
    Console.Write("Chọn chức năng (1-5): ");
});

hubConnection.Reconnected += async _ =>
{
    try
    {
        await hubConnection.InvokeAsync("JoinStudentGroup", studentId);
        Console.WriteLine($"\n[SIGNALR] Đã kết nối lại và vào lại nhóm {studentId}.");
    }
    catch (Exception ex)
    {
        Console.WriteLine($"\n[SIGNALR] Kết nối lại thành công nhưng vào nhóm thất bại: {ex.Message}");
    }
};

try
{
    await hubConnection.StartAsync();
    await hubConnection.InvokeAsync("JoinStudentGroup", studentId);
    Console.WriteLine($"[SIGNALR] Đã kết nối {hubUrl} (nhóm sinh viên: {studentId}).");
}
catch (Exception ex)
{
    Console.WriteLine($"[CẢNH BÁO] Chưa kết nối được SignalR ({hubUrl}): {ex.Message}");
    Console.WriteLine("           Vẫn có thể gọi REST API bình thường và xem điểm qua mục 3 hoặc 4.");
}

// Vòng lặp menu chính trên Console.
while (true)
{
    Console.WriteLine();
    Console.WriteLine($"--- HỆ THỐNG NỘP BÀI ({studentId}) ---");
    Console.WriteLine("1. Xem danh sách bài tập (GET /assignments)");
    Console.WriteLine("2. Nộp bài (POST /assignments/{id}/submissions)");
    Console.WriteLine("3. Xem chi tiết 1 bài nộp (GET /submissions/{id})");
    Console.WriteLine("4. Xem tất cả bài nộp của tôi (GET /students/{studentId}/submissions)");
    Console.WriteLine("5. Thoát");
    Console.Write("Chọn chức năng (1-5): ");

    var choice = Console.ReadLine()?.Trim();

    try
    {
        switch (choice)
        {
            case "1":
                await ListAssignmentsAsync(http);
                break;
            case "2":
                await SubmitAssignmentAsync(http, studentId);
                break;
            case "3":
                await GetSubmissionDetailAsync(http);
                break;
            case "4":
                await ListMySubmissionsAsync(http, studentId);
                break;
            case "5":
                Console.WriteLine("Tạm biệt!");
                return;
            default:
                Console.WriteLine("Lựa chọn không hợp lệ, vui lòng nhập từ 1 đến 5.");
                break;
        }
    }
    catch (HttpRequestException ex)
    {
        Console.WriteLine($"[LỖI HTTP] Không gọi được SubmissionApi ({apiBaseUrl}): {ex.Message}");
    }
}

// ===== Các hàm gọi REST API (tách rõ để dễ đọc từng request khi vấn đáp) =====

// Gửi GET {ApiBaseUrl}/assignments
static async Task ListAssignmentsAsync(HttpClient http)
{
    var assignments = await http.GetFromJsonAsync<List<AssignmentDto>>("/assignments");

    if (assignments is null || assignments.Count == 0)
    {
        Console.WriteLine("Chưa có bài tập nào.");
        return;
    }

    Console.WriteLine("\nDanh sách bài tập:");
    foreach (var a in assignments)
    {
        Console.WriteLine($"  [{a.Id}] {a.Title}");
        Console.WriteLine($"      {a.Description}");
    }
}

// Gửi POST {ApiBaseUrl}/assignments/{id}/submissions kèm JSON body { studentId, content }
static async Task SubmitAssignmentAsync(HttpClient http, string studentId)
{
    Console.Write("Nhập ID bài tập: ");
    if (!int.TryParse(Console.ReadLine()?.Trim(), out var assignmentId))
    {
        Console.WriteLine("ID bài tập phải là số nguyên.");
        return;
    }

    Console.Write("Nhập nội dung bài làm: ");
    var content = Console.ReadLine() ?? string.Empty;

    var requestBody = new CreateSubmissionRequest(studentId, content);
    using var response = await http.PostAsJsonAsync($"/assignments/{assignmentId}/submissions", requestBody);

    Console.WriteLine($"HTTP Status: {(int)response.StatusCode} {response.StatusCode}");

    if (response.IsSuccessStatusCode)
    {
        var submission = await response.Content.ReadFromJsonAsync<SubmissionDto>();
        if (submission is not null)
        {
            PrintSubmission(submission);
            Console.WriteLine("Đã gửi vào hàng đợi chấm, chờ khoảng 2 giây để nhận thông báo SignalR...");
        }
        return;
    }

    var errorBody = await response.Content.ReadAsStringAsync();
    Console.WriteLine($"Chi tiết lỗi: {errorBody}");
}

// Gửi GET {ApiBaseUrl}/submissions/{id}
static async Task GetSubmissionDetailAsync(HttpClient http)
{
    Console.Write("Nhập mã bài nộp (Guid): ");
    if (!Guid.TryParse(Console.ReadLine()?.Trim(), out var submissionId))
    {
        Console.WriteLine("Mã bài nộp không đúng định dạng Guid.");
        return;
    }

    using var response = await http.GetAsync($"/submissions/{submissionId}");
    Console.WriteLine($"HTTP Status: {(int)response.StatusCode} {response.StatusCode}");

    if (response.StatusCode == HttpStatusCode.NotFound)
    {
        Console.WriteLine("Không tìm thấy bài nộp.");
        return;
    }

    response.EnsureSuccessStatusCode();
    var submission = await response.Content.ReadFromJsonAsync<SubmissionDto>();
    if (submission is not null)
    {
        PrintSubmission(submission);
    }
}

// Gửi GET {ApiBaseUrl}/students/{studentId}/submissions
static async Task ListMySubmissionsAsync(HttpClient http, string studentId)
{
    var submissions = await http.GetFromJsonAsync<List<SubmissionDto>>(
        $"/students/{Uri.EscapeDataString(studentId)}/submissions");

    if (submissions is null || submissions.Count == 0)
    {
        Console.WriteLine($"Sinh viên {studentId} chưa có bài nộp nào.");
        return;
    }

    Console.WriteLine($"\nDanh sách bài nộp của {studentId} ({submissions.Count} bài):");
    foreach (var s in submissions)
    {
        PrintSubmission(s);
    }
}

static void PrintSubmission(SubmissionDto s)
{
    var scoreText = s.Score.HasValue ? $"{s.Score.Value}/10" : "(chưa có)";
    var feedbackText = string.IsNullOrWhiteSpace(s.Feedback) ? "(chưa có)" : s.Feedback;

    Console.WriteLine($"  - Id: {s.Id}");
    Console.WriteLine($"    Bài tập: {s.AssignmentId} | Trạng thái: {s.Status} | Điểm: {scoreText}");
    Console.WriteLine($"    Nhận xét: {feedbackText}");
    Console.WriteLine($"    Nộp lúc: {s.SubmittedAt.ToLocalTime():HH:mm:ss dd/MM/yyyy}");
}
