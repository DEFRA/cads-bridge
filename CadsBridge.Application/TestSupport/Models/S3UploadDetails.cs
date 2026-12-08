namespace CadsBridge.Application.TestSupport.Models;

public record S3UploadDetails(string Key, long Size, string BucketName, DateTimeOffset UploadTime);