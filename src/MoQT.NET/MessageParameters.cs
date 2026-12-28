namespace MoQT.NET;

internal enum ParameterType : byte
{
    ObjectDeliveryTimeout = 0x02,
    AuthorizationToken = 0x03,
    RendezvousTimeout = 0x04,
    SubgroupDeliveryTimeout = 0x06,
    Expires = 0x08,
    LargestObject = 0x09,
    Forward = 0x10,
    SubscriberPriority = 0x20,
    LocationFilter = 0x21,
    GroupOrder = 0x22,
    FillParameters = 0x23,
    SubgroupFilter = 0x25,
    ObjectIdFilter = 0x26,
    PriorityFilter = 0x27,
    ObjectPropertyFilter = 0x28,
    NewGroupRequest = 0x32,
    IncludeProperties = 0x35,
}

/// <summary>The messages that have parameters.</summary>
internal enum ParameterScope
{
    Subscribe,
    SubscribeOk,
    Publish,
    PublishOk,
    SubscriptionUpdate,
    SubscriptionUpdateOk,
}

internal enum GroupOrder : byte
{
    Ascending = 1,
    Descending = 2,
}

/// <summary>Drafts 18 and 22, section "Message Parameters": the optional part of a message. Null means that a parameter isn't there.</summary>
internal sealed class MessageParameters
{
    private readonly List<(ParameterType Type, object Value)> _values = []; // In order of their type.

    public ulong? ObjectDeliveryTimeout
    {
        get => Get<ulong>(ParameterType.ObjectDeliveryTimeout);
        set => Set(ParameterType.ObjectDeliveryTimeout, value);
    }

    public ulong? SubgroupDeliveryTimeout
    {
        get => Get<ulong>(ParameterType.SubgroupDeliveryTimeout);
        set => Set(ParameterType.SubgroupDeliveryTimeout, value);
    }

    public ulong? Expires
    {
        get => Get<ulong>(ParameterType.Expires);
        set => Set(ParameterType.Expires, value);
    }

    public Location? LargestObject
    {
        get => Get<Location>(ParameterType.LargestObject);
        set => Set(ParameterType.LargestObject, value);
    }

    public bool? Forward
    {
        get => Get<byte>(ParameterType.Forward) is { } value ? value == 1 : null;
        set => Set(ParameterType.Forward, value is { } forward ? Convert.ToByte(forward) : null);
    }

    public byte? SubscriberPriority
    {
        get => Get<byte>(ParameterType.SubscriberPriority);
        set => Set(ParameterType.SubscriberPriority, value);
    }

    public LocationFilter? Filter
    {
        get => Get<LocationFilter>(ParameterType.LocationFilter);
        set => Set(ParameterType.LocationFilter, value);
    }

    /// <summary>Draft 22, section "FILL PARAMETERS Parameter": asks for older objects too, on a stream of their own.</summary>
    public bool HasFill => _values.Exists(value => value.Type == ParameterType.FillParameters);

    public GroupOrder? GroupOrder
    {
        get => (GroupOrder?)Get<byte>(ParameterType.GroupOrder);
        set => Set(ParameterType.GroupOrder, (byte?)value);
    }

    public static MessageParameters Read(ref MessageReader reader, MoqtDraft draft, ParameterScope scope)
    {
        var parameters = new MessageParameters();
        ReadOnlySpan<byte> allowed = draft.ParametersOf(scope);
        ulong last = 0;
        for (ulong count = reader.ReadNumber(); count > 0; count--)
        {
            ulong key = reader.ReadKey();
            var type = (ParameterType)key;
            if (key > byte.MaxValue || !allowed.Contains((byte)key) || (key == last && !CanRepeat(type)))
            {
                throw new MoqtException(SessionError.ProtocolViolation, $"A message has the parameter 0x{key:x}, which can't be there.");
            }

            parameters._values.Add((type, ReadValue(ref reader, type, draft)));
            last = key;
        }

        return parameters;
    }

    /// <summary>Writes how many parameters there are, then each of them.</summary>
    public void Write(MessageWriter writer, MoqtDraft draft, ParameterScope scope)
    {
        ReadOnlySpan<byte> allowed = draft.ParametersOf(scope);
        writer.WriteNumber((ulong)_values.Count);
        foreach ((ParameterType type, object value) in _values)
        {
            if (!allowed.Contains((byte)type))
            {
                throw new NotSupportedException($"{draft} has no {type} in {scope}.");
            }

            writer.WriteKey((ulong)type);
            switch (value)
            {
                case ulong number:
                    writer.WriteNumber(number);
                    break;
                case byte small:
                    writer.WriteByte(small);
                    break;
                case Location location:
                    writer.WriteNumber(location.Group);
                    writer.WriteNumber(location.Object);
                    break;
                case LocationFilter filter:
                    draft.WriteFilter(writer, filter);
                    break;
                case byte[] bytes:
                    writer.WriteBytes(bytes);
                    break;
            }
        }
    }

    /// <summary>Draft 22, section "Range Filters": they're only for a side that says how many it takes, and we never do.</summary>
    public void ThrowIfUnsupported()
    {
        if (_values.Exists(value => IsRangeFilter(value.Type)))
        {
            throw new RequestException(new(RequestError.InvalidFilter, RetryInterval: 0, "Range filters aren't supported."));
        }
    }

    // Sections "Authorization Token Compression" and "Range Filters"
    private static bool CanRepeat(ParameterType type) => type == ParameterType.AuthorizationToken || IsRangeFilter(type);

    private static bool IsRangeFilter(ParameterType type) => type is ParameterType.SubgroupFilter
        or ParameterType.ObjectIdFilter or ParameterType.PriorityFilter or ParameterType.ObjectPropertyFilter;

    private static object ReadValue(ref MessageReader reader, ParameterType type, MoqtDraft draft) => type switch
    {
        ParameterType.LargestObject => new Location(reader.ReadNumber(), reader.ReadNumber()),
        ParameterType.Forward or ParameterType.IncludeProperties => reader.ReadByte(0, 1),
        ParameterType.SubscriberPriority => reader.ReadByte(0, byte.MaxValue),
        ParameterType.GroupOrder => reader.ReadByte(1, 2),
        ParameterType.LocationFilter => draft.ReadFilter(ref reader),
        ParameterType.FillParameters => reader.ReadBytes().ToArray(),
        _ when CanRepeat(type) => reader.ReadBytes().ToArray(),
        _ => reader.ReadNumber(),
    };

    private T? Get<T>(ParameterType type)
        where T : struct => (T?)_values.Find(value => value.Type == type).Value;

    private void Set(ParameterType type, object? value)
    {
        _values.RemoveAll(other => other.Type == type);
        if (value is not null)
        {
            _values.Insert(_values.Count(other => other.Type < type), (type, value));
        }
    }
}
