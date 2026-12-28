namespace MoQT.NET;

internal sealed class MoqtDraft22() : MoqtDraft(22)
{
    /// <summary>Section "LOCATION FILTER Parameter": the filter's type, then its fields.</summary>
    public override void WriteFilter(MessageWriter writer, LocationFilter filter)
    {
        writer.WriteNumber((ulong)filter.Type);
        if (filter.Type == LocationFilterType.RelativeStart)
        {
            writer.WriteNumber(filter.Start.Group);
        }

        filter.WriteFields(writer);
    }

    public override LocationFilter ReadFilter(ref MessageReader reader)
    {
        ulong number = reader.ReadNumber();
        var type = (LocationFilterType)number;
        return type switch
        {
            LocationFilterType.RelativeStart => new(type, new(reader.ReadNumber(), 0)),
            <= LocationFilterType.NextObject => LocationFilter.ReadFields(ref reader, type),
            _ => throw UnknownFilter(number),
        };
    }
}
