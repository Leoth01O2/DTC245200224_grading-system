using Microsoft.EntityFrameworkCore;

namespace Shared.Data;

/// <summary>
/// DbContext dùng chung giữa SubmissionApi và GradingWorker để truy cập PostgreSQL.
/// </summary>
public class AppDbContext(DbContextOptions<AppDbContext> options) : DbContext(options)
{
    public DbSet<Assignment> Assignments => Set<Assignment>();
    public DbSet<Submission> Submissions => Set<Submission>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Assignment>(entity =>
        {
            entity.ToTable("assignments");
            entity.HasKey(a => a.Id);
            entity.Property(a => a.Title).IsRequired().HasMaxLength(200);
            entity.Property(a => a.Description).IsRequired();
            entity.Property(a => a.ExpectedKeywords).IsRequired().HasMaxLength(500);
        });

        modelBuilder.Entity<Submission>(entity =>
        {
            entity.ToTable("submissions");
            entity.HasKey(s => s.Id);
            entity.Property(s => s.StudentId).IsRequired().HasMaxLength(50);
            entity.Property(s => s.Content).IsRequired();
            entity.Property(s => s.Status).IsRequired().HasMaxLength(20);
            entity.Property(s => s.Feedback).HasMaxLength(500);

            entity.HasOne(s => s.Assignment)
                .WithMany()
                .HasForeignKey(s => s.AssignmentId)
                .OnDelete(DeleteBehavior.Cascade);
        });
    }
}
