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
}