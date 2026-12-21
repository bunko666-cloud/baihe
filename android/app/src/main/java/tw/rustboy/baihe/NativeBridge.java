package tw.rustboy.baihe;

public class NativeBridge {
    static {
        System.loadLibrary("baihe_android");
    }

    public static native String startNode(String dataDir, String relayUrl);
    public static native String getStatus();
    public static native String registerAndSync(String serverTicket, String deviceName);
    public static native String sendEnvelope(
            String peerTicket,
            String topic,
            String level,
            String title,
            String body,
            String replyTo,
            String actionPicked,
            String senderName
    );
    public static native String getAllEvents();
    public static native String pollNewEvents();
    public static native void stopNode();
}
