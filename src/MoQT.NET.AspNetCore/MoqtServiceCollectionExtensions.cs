using System.Diagnostics.CodeAnalysis;
using System.Security.Cryptography.X509Certificates;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using MoQT.NET;
using MoQT.NET.AspNetCore;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>Adds MoQT servers to an application.</summary>
/// <remarks>
/// Let the container make the application's tracks, so that it ends them when the application stops:
/// <code>
/// builder.Services.AddMoqtServer&lt;ChatHandler&gt;(4443, certificate);
/// builder.Services.AddSingleton(_ =&gt; new PublishedTrack(new(["chat"], "room")));
/// </code>
/// What was written last still arrives then, if nothing has used the track before the server started. So add the server before other services
/// that start with the application and use a track, and don't ask for a track before <c>app.Run()</c>.
/// <para>
/// Web pages can only connect from the websites in <see cref="MoqtOptions.AllowedOrigins"/>. If that isn't set, those in the application's default
/// CORS policy can, from <c>AddCors(cors =&gt; cors.AddDefaultPolicy(...))</c>. Policies with a name don't count. The application's own website
/// has to be in there too, though ordinary requests to it don't need that.
/// </para>
/// <para>
/// Each session can make MoQT.NET hold up to 36 MiB with the default <see cref="MoqtOptions"/>, with MsQuic holding its own received memory
/// besides; <see cref="MoqtOptions.MaxUnreadBytes"/> says how that adds up and how to lower it. Set <see cref="MoqtOptions.MaxSessions"/> and
/// <see cref="MoqtOptions.MaxSessionsPerAddress"/> to limit how many clients connect at once. A handler can close a session by returning at once.
/// </para>
/// </remarks>
public static class MoqtServiceCollectionExtensions
{
    /// <summary>Accepts sessions while the application runs. It doesn't start if the port is taken or the certificate can't be used.</summary>
    /// <typeparam name="THandler">What to do with each session.</typeparam>
    /// <param name="services">The application's services.</param>
    /// <param name="port">The UDP port. It can have the same number as a TCP port of the application.</param>
    /// <param name="certificate">The server's certificate, with its private key. On Windows, that can't be only in memory.</param>
    /// <param name="options">How to accept clients, if the defaults don't fit.</param>
    public static IServiceCollection AddMoqtServer<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] THandler>(
        this IServiceCollection services, int port, X509Certificate2 certificate, MoqtOptions? options = null)
        where THandler : MoqtHandler =>
        services.AddMoqtServer<THandler>(_ => new MoqtListener(port, certificate, options));

    /// <summary>Accepts sessions while the application runs, with a listener that the application makes itself, for example to replace its certificate later.</summary>
    /// <typeparam name="THandler">What to do with each session.</typeparam>
    /// <param name="services">The application's services.</param>
    /// <param name="listen">Makes the listener when the application starts. The server disposes of it, also if the application then fails to start.</param>
    public static IServiceCollection AddMoqtServer<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] THandler>(
        this IServiceCollection services, Func<IServiceProvider, MoqtListener> listen)
        where THandler : MoqtHandler
    {
        services.TryAddScoped<THandler>();
        return services.AddSingleton<IHostedService>(provider => ActivatorUtilities.CreateInstance<MoqtServer>(
            provider, listen, (Func<IServiceProvider, MoqtHandler>)(scope => scope.GetRequiredService<THandler>())));
    }
}
