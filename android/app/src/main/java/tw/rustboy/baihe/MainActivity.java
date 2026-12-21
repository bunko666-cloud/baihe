package tw.rustboy.baihe;

import android.Manifest;
import android.app.Activity;
import android.content.ClipData;
import android.content.ClipboardManager;
import android.content.Context;
import android.content.Intent;
import android.content.SharedPreferences;
import android.content.pm.PackageManager;
import android.graphics.Color;
import android.graphics.Typeface;
import android.graphics.drawable.GradientDrawable;
import android.os.Build;
import android.os.Bundle;
import android.os.Handler;
import android.os.Looper;
import android.view.Gravity;
import android.view.View;
import android.widget.Button;
import android.widget.EditText;
import android.widget.LinearLayout;
import android.widget.ScrollView;
import android.widget.TextView;
import android.widget.Toast;

import org.json.JSONArray;
import org.json.JSONObject;

import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class MainActivity extends Activity {
    private static final String PREFS_NAME = "baihe_prefs";
    private static final String KEY_SERVER_TICKET = "server_ticket";
    private static final String KEY_DEVICE_NAME = "device_name";
    private static final int REQ_POST_NOTIF = 4001;

    private TextView tvModeBadge;
    private TextView tvSubInfo;
    private EditText etDeviceName;
    private EditText etServerTicket;
    private EditText etMessage;
    private LinearLayout cardsContainer;
    private ScrollView scrollMessages;

    private Button btnFilterAll;
    private Button btnFilterAlert;
    private Button btnFilterApproval;
    private Button btnFilterChat;

    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final Handler mainHandler = new Handler(Looper.getMainLooper());
    private final SimpleDateFormat timeFmt = new SimpleDateFormat("HH:mm:ss", Locale.getDefault());

    private String myTicket = "";
    private String activeFilter = "all"; // all | alert | approval | chat
    private String lastRenderedJson = "";
    private String lastRenderedFilter = "";
    private boolean pollingActive = false;

    @Override
    protected void onCreate(Bundle savedInstanceState) {
        super.onCreate(savedInstanceState);
        setContentView(R.layout.activity_main);

        tvModeBadge = findViewById(R.id.tvModeBadge);
        tvSubInfo = findViewById(R.id.tvSubInfo);
        etDeviceName = findViewById(R.id.etDeviceName);
        etServerTicket = findViewById(R.id.etServerTicket);
        etMessage = findViewById(R.id.etMessage);
        cardsContainer = findViewById(R.id.cardsContainer);
        scrollMessages = findViewById(R.id.scrollMessages);

        btnFilterAll = findViewById(R.id.btnFilterAll);
        btnFilterAlert = findViewById(R.id.btnFilterAlert);
        btnFilterApproval = findViewById(R.id.btnFilterApproval);
        btnFilterChat = findViewById(R.id.btnFilterChat);

        SharedPreferences prefs = getSharedPreferences(PREFS_NAME, MODE_PRIVATE);
        String savedTicket = prefs.getString(KEY_SERVER_TICKET, "");
        String savedName = prefs.getString(KEY_DEVICE_NAME, "Android-A56");
        etServerTicket.setText(savedTicket);
        etDeviceName.setText(savedName);

        requestNotificationPermissionIfNeeded();
        startForegroundNodeService();

        findViewById(R.id.btnPaste).setOnClickListener(v -> pasteTicket());
        findViewById(R.id.btnBindSync).setOnClickListener(v -> bindAndSync(false));
        findViewById(R.id.btnCopyMine).setOnClickListener(v -> copyMyTicket());
        findViewById(R.id.btnSend).setOnClickListener(v -> sendFreeText());

        btnFilterAll.setOnClickListener(v -> setFilter("all"));
        btnFilterAlert.setOnClickListener(v -> setFilter("alert"));
        btnFilterApproval.setOnClickListener(v -> setFilter("approval"));
        btnFilterChat.setOnClickListener(v -> setFilter("chat"));

        initRustNode(savedTicket);
    }

    @Override
    protected void onResume() {
        super.onResume();
        pollingActive = true;
        scheduleRefresh();
    }

    @Override
    protected void onPause() {
        super.onPause();
        pollingActive = false;
    }

    private void requestNotificationPermissionIfNeeded() {
        if (Build.VERSION.SDK_INT >= 33) {
            if (checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS)
                    != PackageManager.PERMISSION_GRANTED) {
                requestPermissions(new String[]{Manifest.permission.POST_NOTIFICATIONS}, REQ_POST_NOTIF);
            }
        }
    }

    private void startForegroundNodeService() {
        try {
            Intent svc = new Intent(this, BaiheForegroundService.class);
            startForegroundService(svc);
        } catch (Throwable ignored) {
        }
    }

    private void initRustNode(String savedTicket) {
        String dataDir = getFilesDir().getAbsolutePath() + "/baihe-node";
        executor.execute(() -> {
            String raw = NativeBridge.startNode(dataDir, "");
            mainHandler.post(() -> {
                try {
                    JSONObject obj = new JSONObject(raw);
                    if (obj.optBoolean("ok", false)) {
                        JSONObject st = obj.optJSONObject("status");
                        if (st != null) {
                            myTicket = st.optString("ticket", "");
                            String nodeId = st.optString("nodeId", "");
                            String shortId = nodeId.length() > 12 ? nodeId.substring(0, 12) + "..." : nodeId;
                            tvModeBadge.setText("待命");
                            tvModeBadge.setTextColor(Color.parseColor("#86EFAC"));
                            tvSubInfo.setText("後量子 X25519+ML-KEM-768 · 本機 " + shortId);
                        }
                        if (savedTicket != null && !savedTicket.trim().isEmpty()) {
                            bindAndSync(true);
                        }
                    } else {
                        tvModeBadge.setText("啟動失敗");
                        tvModeBadge.setTextColor(Color.parseColor("#FCA5A5"));
                        tvSubInfo.setText(obj.optString("error", "節點初始化失敗"));
                    }
                } catch (Throwable e) {
                    tvModeBadge.setText("錯誤");
                }
            });
        });
    }

    private void pasteTicket() {
        ClipboardManager cm = (ClipboardManager) getSystemService(Context.CLIPBOARD_SERVICE);
        if (cm != null && cm.hasPrimaryClip()) {
            ClipData clip = cm.getPrimaryClip();
            if (clip != null && clip.getItemCount() > 0 && clip.getItemAt(0).getText() != null) {
                String pasted = clip.getItemAt(0).getText().toString().trim();
                etServerTicket.setText(pasted);
                savePrefs();
                Toast.makeText(this, "已貼上伺服器連線碼", Toast.LENGTH_SHORT).show();
            }
        }
    }

    private void copyMyTicket() {
        if (myTicket == null || myTicket.isEmpty()) {
            Toast.makeText(this, "本機連線碼尚未就緒", Toast.LENGTH_SHORT).show();
            return;
        }
        ClipboardManager cm = (ClipboardManager) getSystemService(Context.CLIPBOARD_SERVICE);
        if (cm != null) {
            cm.setPrimaryClip(ClipData.newPlainText("Baihe Ticket", myTicket));
            Toast.makeText(this, "已複製本機連線碼", Toast.LENGTH_SHORT).show();
        }
    }

    private void savePrefs() {
        SharedPreferences prefs = getSharedPreferences(PREFS_NAME, MODE_PRIVATE);
        prefs.edit()
                .putString(KEY_SERVER_TICKET, etServerTicket.getText().toString().trim())
                .putString(KEY_DEVICE_NAME, getDeviceName())
                .apply();
    }

    private String getDeviceName() {
        String n = etDeviceName.getText().toString().trim();
        return n.isEmpty() ? "Android-A56" : n;
    }

    private void bindAndSync(boolean silent) {
        String serverTicket = etServerTicket.getText().toString().trim();
        String devName = getDeviceName();
        if (serverTicket.isEmpty()) {
            if (!silent) {
                Toast.makeText(this, "請先貼上伺服器連線碼", Toast.LENGTH_SHORT).show();
            }
            return;
        }
        savePrefs();
        tvModeBadge.setText("同步中...");
        executor.execute(() -> {
            String raw = NativeBridge.registerAndSync(serverTicket, devName);
            mainHandler.post(() -> {
                try {
                    JSONObject obj = new JSONObject(raw);
                    if (obj.optBoolean("ok", false)) {
                        String mode = obj.optString("mode", "direct").toUpperCase(Locale.US);
                        int pending = obj.optInt("pendingCount", 0);
                        tvModeBadge.setText(mode + " · 已綁定");
                        tvModeBadge.setTextColor(Color.parseColor("#86EFAC"));
                        if (!silent || pending > 0) {
                            String msg = pending > 0
                                    ? ("已連線同步，正在補發 " + pending + " 則離線通知")
                                    : ("已與伺服器完成綁定 (" + mode + ")");
                            Toast.makeText(this, msg, Toast.LENGTH_SHORT).show();
                        }
                    } else {
                        tvModeBadge.setText("連線失敗");
                        tvModeBadge.setTextColor(Color.parseColor("#FCA5A5"));
                        if (!silent) {
                            Toast.makeText(this, "同步失敗：" + obj.optString("error", ""), Toast.LENGTH_LONG).show();
                        }
                    }
                } catch (Throwable e) {
                    tvModeBadge.setText("同步錯誤");
                }
            });
        });
    }

    private void sendFreeText() {
        String serverTicket = etServerTicket.getText().toString().trim();
        String text = etMessage.getText().toString().trim();
        if (serverTicket.isEmpty()) {
            Toast.makeText(this, "請先貼上伺服器連線碼", Toast.LENGTH_SHORT).show();
            return;
        }
        if (text.isEmpty()) {
            return;
        }
        savePrefs();
        String devName = getDeviceName();
        etMessage.setText("");

        executor.execute(() -> {
            String raw = NativeBridge.sendEnvelope(
                    serverTicket,
                    "chat",
                    "info",
                    "來自 " + devName + " 的訊息",
                    text,
                    "",
                    "",
                    devName
            );
            mainHandler.post(() -> handleSendResult(raw, "訊息已加密送達"));
        });
    }

    private void sendActionReply(String envelopeId, String topic, String actionLabel) {
        String serverTicket = etServerTicket.getText().toString().trim();
        if (serverTicket.isEmpty()) {
            Toast.makeText(this, "尚未設定伺服器連線碼", Toast.LENGTH_SHORT).show();
            return;
        }
        String devName = getDeviceName();
        Toast.makeText(this, "正在回傳「" + actionLabel + "」...", Toast.LENGTH_SHORT).show();

        executor.execute(() -> {
            String raw = NativeBridge.sendEnvelope(
                    serverTicket,
                    topic,
                    "info",
                    "按鈕回覆：" + actionLabel,
                    devName + " 點擊了「" + actionLabel + "」",
                    envelopeId,
                    actionLabel,
                    devName
            );
            mainHandler.post(() -> handleSendResult(raw, "已回傳「" + actionLabel + "」"));
        });
    }

    private void handleSendResult(String raw, String okMsg) {
        try {
            JSONObject obj = new JSONObject(raw);
            if (obj.optBoolean("ok", false)) {
                String mode = obj.optString("mode", "direct").toUpperCase(Locale.US);
                long step = obj.optLong("dhStep", 1);
                tvModeBadge.setText(mode + " · step " + step);
                tvModeBadge.setTextColor(Color.parseColor("#86EFAC"));
                Toast.makeText(this, okMsg + " (" + mode + " · step " + step + ")", Toast.LENGTH_SHORT).show();
                refreshEventsOnce();
            } else {
                Toast.makeText(this, "傳送失敗：" + obj.optString("error", ""), Toast.LENGTH_LONG).show();
            }
        } catch (Throwable e) {
            Toast.makeText(this, "傳送異常", Toast.LENGTH_SHORT).show();
        }
    }

    private void setFilter(String filter) {
        activeFilter = filter;
        styleFilterBtn(btnFilterAll, "all".equals(filter));
        styleFilterBtn(btnFilterAlert, "alert".equals(filter));
        styleFilterBtn(btnFilterApproval, "approval".equals(filter));
        styleFilterBtn(btnFilterChat, "chat".equals(filter));
        renderEvents(lastRenderedJson, true);
    }

    private void styleFilterBtn(Button btn, boolean active) {
        btn.setBackgroundColor(Color.parseColor(active ? "#0284C7" : "#1E293B"));
        btn.setTextColor(Color.parseColor(active ? "#FFFFFF" : "#CBD5E1"));
    }

    private void scheduleRefresh() {
        if (!pollingActive) return;
        refreshEventsOnce();
        mainHandler.postDelayed(this::scheduleRefresh, 2000);
    }

    private void refreshEventsOnce() {
        executor.execute(() -> {
            String raw = NativeBridge.getAllEvents();
            mainHandler.post(() -> renderEvents(raw, false));
        });
    }

    private boolean matchesFilter(String topic) {
        if ("all".equals(activeFilter)) return true;
        String t = topic == null ? "" : topic.toLowerCase(Locale.US);
        if ("alert".equals(activeFilter)) return t.startsWith("monitor");
        if ("approval".equals(activeFilter)) return t.startsWith("approval");
        if ("chat".equals(activeFilter)) return !t.startsWith("monitor") && !t.startsWith("approval");
        return true;
    }

    private void renderEvents(String raw, boolean force) {
        if (raw == null) raw = "[]";
        if (!force && raw.equals(lastRenderedJson) && activeFilter.equals(lastRenderedFilter)) {
            return;
        }
        lastRenderedJson = raw;
        lastRenderedFilter = activeFilter;

        cardsContainer.removeAllViews();
        try {
            JSONArray arr = new JSONArray(raw);
            int shown = 0;
            for (int i = arr.length() - 1; i >= 0; i--) {
                JSONObject ev = arr.optJSONObject(i);
                if (ev == null) continue;
                String type = ev.optString("type", "");
                if (!"envelope_received".equals(type) && !"envelope_sent".equals(type)) {
                    continue;
                }
                JSONObject env = ev.optJSONObject("envelope");
                if (env == null) continue;
                String topic = env.optString("topic", "chat");
                if (!matchesFilter(topic)) continue;

                cardsContainer.addView(buildEnvelopeCard(ev, env, "envelope_received".equals(type)));
                shown++;
            }
            if (shown == 0) {
                TextView empty = new TextView(this);
                empty.setText("目前沒有符合條件的訊息紀錄，請貼上伺服器連線碼並按「綁定並同步」。");
                empty.setTextColor(Color.parseColor("#94A3B8"));
                empty.setTextSize(13f);
                empty.setPadding(16, 28, 16, 28);
                empty.setGravity(Gravity.CENTER);
                cardsContainer.addView(empty);
            }
        } catch (Throwable ignored) {
        }
    }

    private View buildEnvelopeCard(JSONObject ev, JSONObject env, boolean isIncoming) {
        LinearLayout card = new LinearLayout(this);
        card.setOrientation(LinearLayout.VERTICAL);
        LinearLayout.LayoutParams lp = new LinearLayout.LayoutParams(
                LinearLayout.LayoutParams.MATCH_PARENT,
                LinearLayout.LayoutParams.WRAP_CONTENT
        );
        lp.setMargins(0, 0, 0, dp(10));
        card.setLayoutParams(lp);
        card.setPadding(dp(12), dp(10), dp(12), dp(10));

        GradientDrawable bg = new GradientDrawable();
        bg.setColor(Color.parseColor(isIncoming ? "#111827" : "#0F1E2E"));
        bg.setCornerRadius(dp(10));
        String level = env.optString("level", "info");
        String borderHex = "critical".equals(level) ? "#991B1B"
                : ("warn".equals(level) ? "#92400E" : "#334155");
        bg.setStroke(dp(1), Color.parseColor(borderHex));
        card.setBackground(bg);

        // Header row: level pill + direction + topic
        LinearLayout head = new LinearLayout(this);
        head.setOrientation(LinearLayout.HORIZONTAL);
        head.setGravity(Gravity.CENTER_VERTICAL);

        TextView pillLevel = makePill(
                level.toUpperCase(Locale.US),
                "critical".equals(level) ? "#EF4444" : ("warn".equals(level) ? "#F59E0B" : "#3B82F6")
        );
        head.addView(pillLevel);

        TextView pillDir = makePill(isIncoming ? "收到" : "已送出", isIncoming ? "#16A34A" : "#475569");
        LinearLayout.LayoutParams dirLp = new LinearLayout.LayoutParams(
                LinearLayout.LayoutParams.WRAP_CONTENT, LinearLayout.LayoutParams.WRAP_CONTENT);
        dirLp.setMargins(dp(6), 0, 0, 0);
        pillDir.setLayoutParams(dirLp);
        head.addView(pillDir);

        TextView tvTopic = new TextView(this);
        tvTopic.setText("  " + env.optString("topic", "chat"));
        tvTopic.setTextColor(Color.parseColor("#94A3B8"));
        tvTopic.setTextSize(11f);
        head.addView(tvTopic);

        card.addView(head);

        // Title
        String title = env.optString("title", "");
        if (!title.isEmpty()) {
            TextView tvTitle = new TextView(this);
            tvTitle.setText(title);
            tvTitle.setTextColor(Color.parseColor("#F8FAFC"));
            tvTitle.setTextSize(15f);
            tvTitle.setTypeface(null, Typeface.BOLD);
            tvTitle.setPadding(0, dp(6), 0, dp(2));
            card.addView(tvTitle);
        }

        // Body
        String body = env.optString("body", "");
        if (!body.isEmpty()) {
            TextView tvBody = new TextView(this);
            tvBody.setText(body);
            tvBody.setTextColor(Color.parseColor("#CBD5E1"));
            tvBody.setTextSize(13f);
            tvBody.setPadding(0, dp(2), 0, dp(4));
            card.addView(tvBody);
        }

        // Action picked badge if present
        String picked = env.optString("actionPicked", "");
        if (!picked.isEmpty()) {
            TextView tvPicked = makePill("按鈕回覆：" + picked, "#059669");
            LinearLayout.LayoutParams pLp = new LinearLayout.LayoutParams(
                    LinearLayout.LayoutParams.WRAP_CONTENT, LinearLayout.LayoutParams.WRAP_CONTENT);
            pLp.setMargins(0, dp(4), 0, dp(4));
            tvPicked.setLayoutParams(pLp);
            card.addView(tvPicked);
        }

        // Interactive action buttons on incoming cards
        JSONArray actions = env.optJSONArray("actions");
        if (isIncoming && actions != null && actions.length() > 0) {
            LinearLayout actRow = new LinearLayout(this);
            actRow.setOrientation(LinearLayout.HORIZONTAL);
            LinearLayout.LayoutParams rowLp = new LinearLayout.LayoutParams(
                    LinearLayout.LayoutParams.MATCH_PARENT, LinearLayout.LayoutParams.WRAP_CONTENT);
            rowLp.setMargins(0, dp(6), 0, dp(4));
            actRow.setLayoutParams(rowLp);

            final String envId = env.optString("id", "");
            final String envTopic = env.optString("topic", "chat");

            for (int j = 0; j < actions.length(); j++) {
                final String label = actions.optString(j, "").trim();
                if (label.isEmpty()) continue;

                Button b = new Button(this);
                b.setText(label);
                b.setTextSize(12f);
                b.setTextColor(Color.WHITE);
                b.setAllCaps(false);
                GradientDrawable btnBg = new GradientDrawable();
                int btnColor = label.contains("駁回") ? Color.parseColor("#B91C1C")
                        : (label.contains("批准") ? Color.parseColor("#15803D") : Color.parseColor("#0284C7"));
                btnBg.setColor(btnColor);
                btnBg.setCornerRadius(dp(6));
                b.setBackground(btnBg);

                LinearLayout.LayoutParams bLp = new LinearLayout.LayoutParams(
                        0, dp(36), 1f);
                if (j > 0) bLp.setMargins(dp(6), 0, 0, 0);
                b.setLayoutParams(bLp);
                b.setOnClickListener(v -> sendActionReply(envId, envTopic, label));
                actRow.addView(b);
            }
            card.addView(actRow);
        }

        // Meta line
        String sender = env.optString("senderName", "");
        long ts = env.optLong("ts", 0);
        String mode = ev.optString("mode", "direct").toUpperCase(Locale.US);
        long step = ev.optLong("dh_step", 1);
        String timeStr = ts > 0 ? timeFmt.format(new Date(ts)) : "-";

        TextView tvMeta = new TextView(this);
        tvMeta.setText(sender + " · " + timeStr + " · " + mode + " · step " + step);
        tvMeta.setTextColor(Color.parseColor("#64748B"));
        tvMeta.setTextSize(11f);
        tvMeta.setPadding(0, dp(4), 0, 0);
        card.addView(tvMeta);

        return card;
    }

    private TextView makePill(String text, String colorHex) {
        TextView tv = new TextView(this);
        tv.setText(text);
        tv.setTextColor(Color.WHITE);
        tv.setTextSize(10f);
        tv.setTypeface(null, Typeface.BOLD);
        tv.setPadding(dp(7), dp(2), dp(7), dp(2));
        GradientDrawable gd = new GradientDrawable();
        gd.setColor(Color.parseColor(colorHex));
        gd.setCornerRadius(dp(12));
        tv.setBackground(gd);
        return tv;
    }

    private int dp(int v) {
        return Math.round(v * getResources().getDisplayMetrics().density);
    }
}
