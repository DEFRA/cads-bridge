namespace CadsBridge.Testing.Support.Constants;

public static class TestEndpointConstants
{
    // # SystemAdmin root url
    public const string SystemAdminRoot = "/api/v1/cads/systemadmin/";

    // ## SqsAdmin
    // ## SqsAdmin root url
    public const string SystemAdminSqsAdminRoot = SystemAdminRoot + "sqs/queues";

    // ### SqsAdmin - GetQueues
    public const string SqsAdminGetQueuesEndpoint = SystemAdminSqsAdminRoot;

    // ### SqsAdmin - GetMetrics
    public const string SqsAdminGetMetricsEndpoint = SystemAdminSqsAdminRoot + "/{0}/metrics";

    // ### SqsAdmin - GetMessages
    public const string SqsAdminGetMessagesEndpoint = SystemAdminSqsAdminRoot + "/{0}/messages";

    // ### SqsAdmin - GetDlqMessages
    public const string SqsAdminGetDlqMessagesEndpoint = SystemAdminSqsAdminRoot + "/{0}/dlq/messages";

    // ### SqsAdmin - GetDlqMetrics
    public const string SqsAdminGetDlqMetricsEndpoint = SystemAdminSqsAdminRoot + "/{0}/dlq/metrics";

    // ### SqsAdmin - ReplayDlq
    public const string SqsAdminReplayDlqEndpoint = SystemAdminSqsAdminRoot + "/{0}/dlq/replay";

    // ### SqsAdmin - ReplayDlqMessage
    public const string SqsAdminReplayDlqMessageEndpoint = SystemAdminSqsAdminRoot + "/{0}/dlq/replay/{1}";

    // # Storage root url
    public const string StorageRoot = "/api/v1/cads/storage/";

    // # Storage
    // ## Storage - Import
    public const string ImportEndpoint = StorageRoot + "import";

    // ## Storage - Split
    public const string SplitEndpoint = StorageRoot + "split";

    // ## Storage - Import
    public const string DataSeedImportEndpoint = StorageRoot + "data-seed/import";

    // # TestSupport root url
    public const string TestSupportRoot = "/api/v1/cads/test-support/";

    // ## Files
    // ## Files root url
    public const string FilesRoot = TestSupportRoot + "files";

    // ### Files - UploadTestFilesToExternalS3
    public const string FilesUploadTestFilesToExternalS3Endpoint = FilesRoot;

    // ### Files - GetInternalFiles
    public const string FilesGetInternalFilesEndpoint = FilesRoot + "/internal";

    // ### Files - DeleteFiles
    public const string FilesDeleteFilesEndpoint = FilesRoot;
}