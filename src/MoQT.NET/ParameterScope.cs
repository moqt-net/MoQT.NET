namespace MoQT.NET;

/// <summary>The messages that have parameters.</summary>
internal enum ParameterScope
{
    Subscribe,
    SubscribeOk,
    Publish,
    PublishOk,
    SubscriptionUpdate,
    SubscriptionUpdateOk,
    Fill,
    SubscribeNamespace,
    Namespace,
}
