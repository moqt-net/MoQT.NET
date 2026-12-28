using System.Text;

namespace MoQT.NET.Tests;

public class MoqtDraftTests
{
    // Drafts 18 and 22, section "Session establishment": a draft's ALPN is "moqt-" and its number.
    [Theory]
    [InlineData(18, "moqt-18")]
    [InlineData(22, "moqt-22")]
    public void Alpn_names_the_draft(int draft, string alpn) =>
        Assert.Equal(alpn, Encoding.ASCII.GetString(((MoqtDraft)draft).ToAlpn()));
}
