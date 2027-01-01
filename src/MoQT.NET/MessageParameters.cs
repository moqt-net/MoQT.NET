namespace MoQT.NET;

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

    /// <summary>Drafts 22 and 23, section "FILL PARAMETERS Parameter": asks for older objects too, on a stream of their own. Null if it doesn't.</summary>
    public MessageParameters? Fill
    {
        get => _values.Find(value => value.Type == ParameterType.FillParameters).Value as MessageParameters;
        set => Set(ParameterType.FillParameters, value);
    }

    public GroupOrder? GroupOrder
    {
        get => (GroupOrder?)Get<byte>(ParameterType.GroupOrder);
        set => Set(ParameterType.GroupOrder, (byte?)value);
    }

    public static MessageParameters Read(ref MessageReader reader, MoqtDraft draft, ParameterScope scope) => Read(ref reader, draft, scope, reader.ReadNumber());

    // Without a count, they take up the rest of the bytes.
    private static MessageParameters Read(ref MessageReader reader, MoqtDraft draft, ParameterScope scope, ulong? count)
    {
        var parameters = new MessageParameters();
        ReadOnlySpan<ParameterType> allowed = draft.ParametersOf(scope);
        ulong last = 0;
        for (ulong i = 0; count is null ? !reader.IsAtEnd : i < count; i++)
        {
            ulong key = reader.ReadKey();
            var type = (ParameterType)key;
            if (key > byte.MaxValue || !allowed.Contains(type) || (key == last && !CanRepeat(type)))
            {
                throw new SessionException(SessionError.InvalidParameter, $"A message has the parameter 0x{key:x}, which can't be there.");
            }

            object value = ReadValue(ref reader, type, draft);
            if (type == draft.PauseParameter)
            {
                value = PauseBit((byte)value, draft); // Keep it internally as FORWARD, so the rest of the library asks one question.
                type = ParameterType.Forward;
            }

            parameters._values.Add((type, value));
            last = key;
        }

        return parameters;
    }

    /// <summary>Writes how many parameters there are, then each of them.</summary>
    public void Write(MessageWriter writer, MoqtDraft draft, ParameterScope scope)
    {
        ReadOnlySpan<ParameterType> allowed = draft.ParametersOf(scope);
        writer.WriteNumber((ulong)_values.Count);
        foreach ((ParameterType type, object value) in _values)
        {
            ParameterType wire = type;
            object written = value;
            if (type == ParameterType.Forward && draft.PauseParameter != ParameterType.Forward)
            {
                wire = draft.PauseParameter; // Draft 23 writes it as PAUSED.
                written = PauseBit((byte)value, draft);
            }

            if (!allowed.Contains(wire))
            {
                throw new NotSupportedException($"{draft} has no {wire} in {scope}.");
            }

            writer.WriteKey((ulong)wire);
            switch (written)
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
                case MessageParameters fill:
                    var inner = new MessageWriter(); // Its keys start from 0 again.
                    fill.Write(inner, draft, ParameterScope.Fill); // With their count, also in draft 22. It isn't clear there, but other libraries do that.
                    if (!draft.HasCountedFillParameters)
                    {
                        writer.WriteNumber((ulong)inner.Written.Length);
                    }

                    writer.WriteRaw(inner.Written);
                    break;
            }
        }
    }

    /// <summary>Draft 22, section "Range Filters": they're only for a side that says how many it takes, and we never do.</summary>
    public void ThrowIfUnsupported()
    {
        if (_values.Concat(Fill?._values ?? []).Any(value => IsRangeFilter(value.Type)))
        {
            throw new RequestException(new(RequestError.InvalidFilter, "Range filters aren't supported."));
        }
    }

    // Sections "Authorization Token Compression" and "Range Filters"
    private static bool CanRepeat(ParameterType type) => type == ParameterType.AuthorizationToken || IsRangeFilter(type);

    private static bool IsRangeFilter(ParameterType type) => type is ParameterType.SubgroupFilter
        or ParameterType.ObjectIdFilter or ParameterType.PriorityFilter or ParameterType.ObjectPropertyFilter;

    // Draft 23's PAUSED is the opposite of FORWARD, so the byte is flipped between the wire and the internal "forwarding" bit, both ways.
    private static byte PauseBit(byte value, MoqtDraft draft) => draft.PauseParameter == ParameterType.Paused ? (byte)(1 - value) : value;

    private static MessageParameters ReadFill(ref MessageReader reader, MoqtDraft draft)
    {
        if (!draft.HasCountedFillParameters)
        {
            var fill = new MessageReader(reader.ReadBytes());
            MessageReader counted = fill;
            if (fill.IsAtEnd || counted.ReadNumber() is not (< (ulong)ParameterType.FillTimeout and ulong count))
            {
                return Read(ref fill, draft, ParameterScope.Fill, count: null);
            }

            // It isn't clear whether their count comes first, so both are read. No type that's allowed here is lower than this one, so a lower number is a count.
            MessageParameters all = Read(ref counted, draft, ParameterScope.Fill, count);
            counted.End();
            return all;
        }

        ulong outer = reader.SwapLastKey(0); // Its parameters are a separate scope, so the key delta starts fresh and is then restored.
        MessageParameters parameters = Read(ref reader, draft, ParameterScope.Fill);
        reader.SwapLastKey(outer);
        return parameters;
    }

    private static object ReadValue(ref MessageReader reader, ParameterType type, MoqtDraft draft) => type switch
    {
        ParameterType.LargestObject => new Location(reader.ReadNumber(), reader.ReadNumber()),
        ParameterType.Forward or ParameterType.Paused or ParameterType.IncludeProperties => reader.ReadByte(0, 1),
        ParameterType.SubscriberPriority => reader.ReadByte(0, byte.MaxValue),
        ParameterType.GroupOrder => reader.ReadByte(1, 2),
        ParameterType.LocationFilter => draft.ReadFilter(ref reader),
        ParameterType.FillParameters => ReadFill(ref reader, draft),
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
