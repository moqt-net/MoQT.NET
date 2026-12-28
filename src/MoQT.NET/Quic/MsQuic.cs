using System.Runtime.InteropServices;

namespace MoQT.NET.Quic;

/// <summary>
/// The parts of Microsoft's native MsQuic library that this library uses. Names and layouts follow its msquic.h.
/// </summary>
internal static unsafe class MsQuic
{
    /// <summary>The size of QUIC_ADDR.</summary>
    public const int AddressSize = 28;

    /// <summary>QUIC_PARAM_LISTENER_LOCAL_ADDRESS.</summary>
    public const uint ListenerLocalAddress = 0x04000000;

    private const uint ApiVersion = 2;

    public static readonly ApiTable* Api = Open();

    /// <summary>MsQuic's worker threads, shared by every connection in the process.</summary>
    public static readonly nint Registration = OpenRegistration();

    public static void ThrowIfFailed(int status, string action)
    {
        if (Failed(status))
        {
            throw new QuicException($"{action} failed with MsQuic status 0x{status:x}.");
        }
    }

    // Windows uses HRESULTs, where a failure is negative. Elsewhere it's an errno, where a failure is positive.
    public static bool Failed(int status) => OperatingSystem.IsWindows() ? status < 0 : status > 0;

    private static ApiTable* Open()
    {
        string name = OperatingSystem.IsWindows() ? "msquic.dll"
            : OperatingSystem.IsMacOS() ? "libmsquic.2.dylib"
            : "libmsquic.so.2";
        nint library = NativeLibrary.Load(name, typeof(MsQuic).Assembly, searchPath: null);
        var open = (delegate* unmanaged<uint, ApiTable**, int>)NativeLibrary.GetExport(library, "MsQuicOpenVersion");
        ApiTable* api;
        ThrowIfFailed(open(ApiVersion, &api), "Opening MsQuic");
        return api;
    }

    private static nint OpenRegistration()
    {
        nint registration;
        ThrowIfFailed(Api->RegistrationOpen(null, &registration), "Starting MsQuic");
        return registration;
    }

    /// <summary>The start of QUIC_API_TABLE, up to the last entry in use. The private entries only hold a place.</summary>
    [StructLayout(LayoutKind.Sequential)]
    public readonly struct ApiTable
    {
        private readonly nint _setContext, _getContext;
        public readonly delegate* unmanaged<nint, delegate* unmanaged<nint, nint, ConnectionEvent*, int>, nint, void> SetConnectionHandler;
        private readonly nint _setParam;
        public readonly delegate* unmanaged<nint, uint, uint*, void*, int> GetParam;
        public readonly delegate* unmanaged<void*, nint*, int> RegistrationOpen;
        private readonly nint _registrationClose, _registrationShutdown;
        public readonly delegate* unmanaged<nint, Buffer*, uint, void*, uint, void*, nint*, int> ConfigurationOpen;
        public readonly delegate* unmanaged<nint, void> ConfigurationClose;
        public readonly delegate* unmanaged<nint, CredentialConfig*, int> ConfigurationLoadCredential;
        public readonly delegate* unmanaged<nint, delegate* unmanaged<nint, nint, ListenerEvent*, int>, nint, nint*, int> ListenerOpen;
        public readonly delegate* unmanaged<nint, void> ListenerClose;
        public readonly delegate* unmanaged<nint, Buffer*, uint, void*, int> ListenerStart;
        private readonly nint _listenerStop;
        public readonly delegate* unmanaged<nint, delegate* unmanaged<nint, nint, ConnectionEvent*, int>, nint, nint*, int> ConnectionOpen;
        public readonly delegate* unmanaged<nint, void> ConnectionClose;
        public readonly delegate* unmanaged<nint, uint, ulong, void> ConnectionShutdown;
        public readonly delegate* unmanaged<nint, nint, ushort, byte*, ushort, int> ConnectionStart;
        public readonly delegate* unmanaged<nint, nint, int> ConnectionSetConfiguration;
    }

    /// <summary>QUIC_BUFFER.</summary>
    public struct Buffer
    {
        public uint Length;
        public byte* Data;
    }

    /// <summary>QUIC_CREDENTIAL_CONFIG.</summary>
    public struct CredentialConfig
    {
        public int Type;
        public uint Flags;
        public Pkcs12* Certificate;
        public byte* Principal;
        public nint Reserved;
        public nint AsyncHandler;
        public uint AllowedCipherSuites;
        public byte* CaCertificateFile;
    }

    /// <summary>QUIC_CERTIFICATE_PKCS12.</summary>
    public struct Pkcs12
    {
        public byte* Data;
        public uint Length;
        public byte* Password;
    }

    /// <summary>QUIC_LISTENER_EVENT, as laid out for a new connection.</summary>
    public struct ListenerEvent
    {
        public const int NewConnection = 0;

        public int Type;
        public void* Info;
        public nint Connection;
    }

    /// <summary>QUIC_CONNECTION_EVENT.</summary>
    [StructLayout(LayoutKind.Explicit)]
    public struct ConnectionEvent
    {
        public const int Connected = 0;
        public const int ShutdownByTransport = 1;
        public const int ShutdownByPeer = 2;
        public const int ShutdownComplete = 3;

        [FieldOffset(0)]
        public int Type;

        [FieldOffset(8)]
        public ConnectedData ConnectedInfo;

        [FieldOffset(8)]
        public int TransportStatus;

        [FieldOffset(8)]
        public ulong PeerErrorCode;
    }

    public struct ConnectedData
    {
        public byte SessionResumed;
        public byte AlpnLength;
        public byte* Alpn;
    }
}
