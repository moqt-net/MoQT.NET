using System.Runtime.CompilerServices;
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

    /// <summary>QUIC_PARAM_CONN_DATAGRAM_SEND_ENABLED.</summary>
    public const uint ConnectionTakesDatagrams = 0x0500000E;

    /// <summary>QUIC_PARAM_CONN_STATISTICS_V2.</summary>
    public const uint ConnectionStatistics = 0x05000016;

    /// <summary>QUIC_PARAM_GLOBAL_LIBRARY_VERSION.</summary>
    private const uint LibraryVersion = 0x01000004;

    /// <summary>QUIC_PARAM_STREAM_PRIORITY.</summary>
    public const uint StreamPriority = 0x08000003;

    /// <summary>QUIC_STREAM_OPEN_FLAG_UNIDIRECTIONAL.</summary>
    public const uint UnidirectionalStream = 0x1;

    /// <summary>QUIC_STREAM_START_FLAG_SHUTDOWN_ON_FAIL.</summary>
    public const uint EndIfNotStarted = 0x4;

    /// <summary>QUIC_STREAM_START_FLAG_INDICATE_PEER_ACCEPT.</summary>
    public const uint ReportPeerAccepted = 0x8;

    /// <summary>QUIC_STREAM_SHUTDOWN_FLAG_ABORT and QUIC_STREAM_SHUTDOWN_FLAG_IMMEDIATE.</summary>
    public const uint AbortNow = 0xE;

    /// <summary>QUIC_SEND_FLAG_FIN.</summary>
    public const uint EndOfStream = 0x4;

    /// <summary>QUIC_STREAM_SHUTDOWN_FLAG_ABORT_SEND.</summary>
    public const uint AbortSending = 0x2;

    /// <summary>QUIC_STREAM_SHUTDOWN_FLAG_ABORT_RECEIVE.</summary>
    public const uint AbortReceiving = 0x4;

    private const uint ApiVersion = 2;

    private static readonly Version s_minVersion = new(2, 4, 3); // The first with StreamMultiReceive. An older one ignores that setting without a word.

    public static readonly ApiTable* Api = Open();

    /// <summary>MsQuic's worker threads, shared by every connection in the process.</summary>
    public static readonly nint Registration = OpenRegistration();

    /// <summary>Loads MsQuic, and says what to do if it isn't there or too old. Whoever needs it first calls this.</summary>
    public static void Load()
    {
        try
        {
            RuntimeHelpers.RunClassConstructor(typeof(MsQuic).TypeHandle);
        }
        catch (TypeInitializationException e)
        {
            throw new QuicException(
                "MsQuic 2 doesn't load. On Linux and macOS, install libmsquic. On Windows, msquic.dll comes with .NET.", inner: e.InnerException);
        }

        uint* parts = stackalloc uint[4];
        uint size = 4 * sizeof(uint);
        ThrowIfFailed(Api->GetParam(0, LibraryVersion, &size, parts), "Reading MsQuic's version");
        ThrowIfTooOld(new((int)parts[0], (int)parts[1], (int)parts[2]));
    }

    public static void ThrowIfTooOld(Version version)
    {
        if (version < s_minVersion)
        {
            throw new QuicException($"MsQuic {version} is too old. MoQT.NET needs {s_minVersion} or later.");
        }
    }

    public static void ThrowIfFailed(int status, string action)
    {
        if (Failed(status))
        {
            throw new QuicException($"{action} failed with MsQuic status 0x{status:x}.");
        }
    }

    /// <summary>What an event returns to refuse something. MsQuic only looks at whether it's a failure.</summary>
    public static int Refused => OperatingSystem.IsWindows() ? -1 : 1;

    /// <summary>QUIC_STATUS_PENDING: the bytes of a receive event don't count as taken yet.</summary>
    public static int Pending => OperatingSystem.IsWindows() ? 0x703E5 : -2;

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
        public readonly delegate* unmanaged<nint, void*, nint, void> SetCallbackHandler;
        public readonly delegate* unmanaged<nint, uint, uint, void*, int> SetParam;
        public readonly delegate* unmanaged<nint, uint, uint*, void*, int> GetParam;
        public readonly delegate* unmanaged<void*, nint*, int> RegistrationOpen;
        private readonly nint _registrationClose, _registrationShutdown;
        public readonly delegate* unmanaged<nint, Buffer*, uint, Settings*, uint, void*, nint*, int> ConfigurationOpen;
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
        private readonly nint _connectionSendResumptionTicket;
        public readonly delegate* unmanaged<nint, uint, delegate* unmanaged<nint, nint, StreamEvent*, int>, nint, nint*, int> StreamOpen;
        public readonly delegate* unmanaged<nint, void> StreamClose;
        public readonly delegate* unmanaged<nint, uint, int> StreamStart;
        public readonly delegate* unmanaged<nint, uint, ulong, int> StreamShutdown;
        public readonly delegate* unmanaged<nint, Buffer*, uint, uint, nint, int> StreamSend;
        public readonly delegate* unmanaged<nint, ulong, void> StreamReceiveComplete;
        private readonly nint _streamReceiveSetEnabled;
        public readonly delegate* unmanaged<nint, Buffer*, uint, uint, void*, int> DatagramSend;
    }

    /// <summary>QUIC_BUFFER.</summary>
    public struct Buffer
    {
        public uint Length;
        public byte* Data;

        public static ReadOnlySpan<byte> ToSpan(Buffer* buffer) => buffer is null ? default : new(buffer->Data, (int)buffer->Length);
    }

    /// <summary>QUIC_CREDENTIAL_TYPE, with those that are in use.</summary>
    public enum CredentialType
    {
        None = 0,
        WindowsCertificate = 3, // QUIC_CREDENTIAL_TYPE_CERTIFICATE_CONTEXT
        Pkcs12 = 6,
    }

    /// <summary>QUIC_CREDENTIAL_CONFIG.</summary>
    public struct CredentialConfig
    {
        public CredentialType Type;
        public uint Flags;
        public void* Certificate;
        public byte* Principal;
        public nint Reserved;
        public nint AsyncHandler;
        public uint AllowedCipherSuites;
        public nint CaCertificateFile;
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
        public NewConnectionInfo* Info;
        public nint Connection;
    }

    /// <summary>The first fields of QUIC_NEW_CONNECTION_INFO. The rest, about the client's name and ALPN, isn't needed here.</summary>
    public struct NewConnectionInfo
    {
        public uint QuicVersion;
        public nint LocalAddress; // A QUIC_ADDR*.
        public nint RemoteAddress; // A QUIC_ADDR*.
    }

    /// <summary>QUIC_CONNECTION_EVENT.</summary>
    [StructLayout(LayoutKind.Explicit)]
    public struct ConnectionEvent
    {
        public const int Connected = 0;
        public const int ShutdownByTransport = 1;
        public const int ShutdownByPeer = 2;
        public const int ShutdownComplete = 3;
        public const int PeerStreamStarted = 6;
        public const int DatagramStateChanged = 10;
        public const int DatagramReceived = 11;
        public const int DatagramSendStateChanged = 12;
        public const int CertificateReceived = 15;

        [FieldOffset(0)]
        public int Type;

        [FieldOffset(8)]
        public ConnectedData ConnectedInfo;

        [FieldOffset(8)]
        public int TransportStatus;

        [FieldOffset(8)]
        public ulong PeerErrorCode;

        [FieldOffset(8)]
        public nint PeerStream;

        [FieldOffset(8)]
        public Buffer* Datagram;

        [FieldOffset(8)]
        public Buffer* Certificate;

        [FieldOffset(8)]
        public void* DatagramSendContext;

        [FieldOffset(10)]
        public ushort MaxDatagramSize;

        [FieldOffset(16)]
        public uint PeerStreamFlags;

        [FieldOffset(24)]
        public Buffer* OtherCertificates;
    }

    /// <summary>QUIC_STATISTICS_V2, with the size that it had in MsQuic 2.0. Only the fields in use have a name.</summary>
    [StructLayout(LayoutKind.Explicit, Size = 188)]
    public struct Statistics
    {
        [FieldOffset(12)]
        public uint RoundTripMicroseconds;

        [FieldOffset(64)]
        public ulong PacketsSent;

        [FieldOffset(80)]
        public ulong PacketsSuspectedLost;

        [FieldOffset(88)]
        public ulong PacketsWronglySuspected;

        [FieldOffset(96)]
        public ulong BytesSent;

        [FieldOffset(152)]
        public ulong BytesReceived;
    }

    public struct ConnectedData
    {
        public byte SessionResumed;
        public byte AlpnLength;
        public byte* Alpn;
    }

    /// <summary>QUIC_STREAM_EVENT.</summary>
    [StructLayout(LayoutKind.Explicit)]
    public struct StreamEvent
    {
        public const int StartComplete = 0;
        public const int Receive = 1;
        public const int SendComplete = 2;
        public const int PeerSendShutdown = 3;
        public const int PeerSendAborted = 4;
        public const int PeerReceiveAborted = 5;
        public const int ShutdownComplete = 7;
        public const int PeerAccepted = 9;
        public const byte PeerAcceptedFlag = 0x1;
        public const byte ClosedByApplicationFlag = 0x2; // On either side.
        public const byte ClosedByPeerFlags = 0x6; // Closed by the application and remotely.

        [FieldOffset(0)]
        public int Type;

        [FieldOffset(24)]
        public byte StartFlags;

        [FieldOffset(8)]
        public ReceiveData Received;

        [FieldOffset(8)]
        public byte SendCanceled;

        [FieldOffset(8)]
        public ulong PeerErrorCode;

        [FieldOffset(8)]
        public byte IsConnectionOver;

        [FieldOffset(9)]
        public byte ShutdownFlags;

        [FieldOffset(16)]
        public ulong ConnectionErrorCode;
    }

    public struct ReceiveData
    {
        public ulong Offset;
        public ulong TotalLength;
        public Buffer* Buffers;
        public uint BufferCount;
        public uint Flags;

        /// <summary>QUIC_RECEIVE_FLAG_FIN: nothing comes after these bytes.</summary>
        public readonly bool IsLast => (Flags & 0x2) != 0;
    }

    /// <summary>QUIC_SETTINGS, with the settings that are in use.</summary>
    [StructLayout(LayoutKind.Explicit, Size = 144)]
    public struct Settings
    {
        public const ulong TimeoutsSet = 0x6;
        public const ulong ConnectionWindowSet = 0x100;
        public const ulong KeepAliveIntervalSet = 0x10000;
        public const ulong CongestionControlSet = 0x20000;
        public const ulong PeerStreamCountsSet = 0xC0000;
        public const ulong DatagramReceiveSet = 0x8000000;
        public const ulong UnidirectionalStreamWindowSet = 0x2000000000;
        public const ulong StreamMultiReceiveSet = 0x40000000000;
        public const byte DatagramReceiveFlag = 0x8;
        public const ulong StreamMultiReceiveFlag = 0x20;

        [FieldOffset(0)]
        public ulong IsSet;

        [FieldOffset(16)]
        public ulong HandshakeIdleTimeout; // In milliseconds, like the others.

        [FieldOffset(24)]
        public ulong IdleTimeout;

        [FieldOffset(56)]
        public uint ConnectionWindow;

        [FieldOffset(88)]
        public uint KeepAliveInterval;

        [FieldOffset(92)]
        public ushort CongestionControl;

        [FieldOffset(94)]
        public ushort PeerBidirectionalStreams;

        [FieldOffset(96)]
        public ushort PeerUnidirectionalStreams;

        [FieldOffset(106)]
        public byte Flags;

        [FieldOffset(120)]
        public ulong MoreFlags;

        [FieldOffset(136)]
        public uint UnidirectionalStreamWindow; // A power of two.
    }
}
