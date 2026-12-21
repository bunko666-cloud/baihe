package tw.rustboy.baihe;

import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.app.Service;
import android.content.Context;
import android.content.Intent;
import android.content.pm.ServiceInfo;
import android.net.wifi.WifiManager;
import android.os.Build;
import android.os.IBinder;

import org.json.JSONArray;
import org.json.JSONObject;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class BaiheForegroundService extends Service {
    private static final String CHANNEL_SERVICE = "baihe_node_service";
    private static final String CHANNEL_HIGH = "baihe_alerts_high";
    private static final String CHANNEL_INFO = "baihe_alerts_info";
    private static final int SERVICE_NOTIF_ID = 2001;

    private WifiManager.MulticastLock multicastLock;
    private ScheduledExecutorService poller;
    private final AtomicInteger alertNotifSeq = new AtomicInteger(3000);

    @Override
    public void onCreate() {
        super.onCreate();
        createChannels();
        acquireMulticastLock();
        startEventPoller();
    }

    @Override
    public int onStartCommand(Intent intent, int flags, int startId) {
        Notification notif = buildServiceNotification();
        if (Build.VERSION.SDK_INT >= 34) {
            startForeground(SERVICE_NOTIF_ID, notif, ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC);
        } else {
            startForeground(SERVICE_NOTIF_ID, notif);
        }
        return START_STICKY;
    }

    @Override
    public void onDestroy() {
        if (poller != null) {
            poller.shutdownNow();
            poller = null;
        }
        if (multicastLock != null && multicastLock.isHeld()) {
            multicastLock.release();
        }
        super.onDestroy();
    }

    @Override
    public IBinder onBind(Intent intent) {
        return null;
    }

    private void startEventPoller() {
        poller = Executors.newSingleThreadScheduledExecutor();
        poller.scheduleWithFixedDelay(() -> {
            try {
                String raw = NativeBridge.pollNewEvents();
                if (raw == null || raw.isEmpty() || "[]".equals(raw)) {
                    return;
                }
                JSONArray arr = new JSONArray(raw);
                for (int i = 0; i < arr.length(); i++) {
                    JSONObject ev = arr.optJSONObject(i);
                    if (ev == null) continue;
                    String type = ev.optString("type", "");
                    if ("envelope_received".equals(type)) {
                        JSONObject env = ev.optJSONObject("envelope");
                        if (env != null) {
                            postAlertNotification(env);
                        }
                    }
                }
            } catch (Throwable ignored) {
            }
        }, 2, 2, TimeUnit.SECONDS);
    }

    private void postAlertNotification(JSONObject env) {
        NotificationManager nm = getSystemService(NotificationManager.class);
        if (nm == null) return;

        String level = env.optString("level", "info");
        String title = env.optString("title", "新訊息");
        String body = env.optString("body", "");
        String topic = env.optString("topic", "chat");

        String channelId = ("critical".equals(level) || "warn".equals(level))
                ? CHANNEL_HIGH
                : CHANNEL_INFO;
        String levelTag = "critical".equals(level)
                ? "[嚴重]"
                : ("warn".equals(level) ? "[警告]" : "[資訊]");

        Intent openIntent = new Intent(this, MainActivity.class);
        openIntent.setFlags(Intent.FLAG_ACTIVITY_SINGLE_TOP | Intent.FLAG_ACTIVITY_CLEAR_TOP);
        PendingIntent pi = PendingIntent.getActivity(
                this,
                alertNotifSeq.get(),
                openIntent,
                PendingIntent.FLAG_IMMUTABLE | PendingIntent.FLAG_UPDATE_CURRENT
        );

        Notification notif = new Notification.Builder(this, channelId)
                .setContentTitle(levelTag + " " + title)
                .setContentText(body.isEmpty() ? ("主題：" + topic) : body)
                .setStyle(new Notification.BigTextStyle().bigText(body + "\n主題：" + topic))
                .setSmallIcon(android.R.drawable.ic_dialog_info)
                .setContentIntent(pi)
                .setAutoCancel(true)
                .build();

        nm.notify(alertNotifSeq.incrementAndGet(), notif);
    }

    private void acquireMulticastLock() {
        try {
            WifiManager wm = (WifiManager) getApplicationContext().getSystemService(Context.WIFI_SERVICE);
            if (wm != null) {
                multicastLock = wm.createMulticastLock("baihe-mdns");
                multicastLock.setReferenceCounted(true);
                multicastLock.acquire();
            }
        } catch (Throwable ignored) {
        }
    }

    private void createChannels() {
        NotificationManager nm = getSystemService(NotificationManager.class);
        if (nm == null) return;

        NotificationChannel svc = new NotificationChannel(
                CHANNEL_SERVICE,
                "台灣百合 Baihe 節點保活",
                NotificationManager.IMPORTANCE_LOW
        );
        nm.createNotificationChannel(svc);

        NotificationChannel high = new NotificationChannel(
                CHANNEL_HIGH,
                "台灣百合 嚴重與警告推播",
                NotificationManager.IMPORTANCE_HIGH
        );
        high.enableVibration(true);
        nm.createNotificationChannel(high);

        NotificationChannel info = new NotificationChannel(
                CHANNEL_INFO,
                "台灣百合 一般資訊通知",
                NotificationManager.IMPORTANCE_DEFAULT
        );
        nm.createNotificationChannel(info);
    }

    private Notification buildServiceNotification() {
        Intent openIntent = new Intent(this, MainActivity.class);
        PendingIntent pi = PendingIntent.getActivity(
                this,
                0,
                openIntent,
                PendingIntent.FLAG_IMMUTABLE | PendingIntent.FLAG_UPDATE_CURRENT
        );
        return new Notification.Builder(this, CHANNEL_SERVICE)
                .setContentTitle("台灣百合 Baihe 節點運行中")
                .setContentText("後量子加密 X25519+ML-KEM-768 · 雙向監控告警待命")
                .setSmallIcon(android.R.drawable.stat_sys_data_bluetooth)
                .setContentIntent(pi)
                .setOngoing(true)
                .build();
    }
}
