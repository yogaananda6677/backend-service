require("dotenv").config();

const express = require("express");
const http = require("http");
const fs = require("fs");
const path = require("path");
const cors = require("cors");
const mqtt = require("mqtt");
const { Server } = require("socket.io");
const db = require("./db");
const axios = require("axios");

// ===============================
// CONFIG
// ===============================
const PORT = Number(process.env.PORT || 3000);
const MQTT_URL = process.env.MQTT_URL || "mqtt://localhost:1883";
const DEFAULT_DEVICE_ID = process.env.DEFAULT_DEVICE_ID || "device001";
const HISTORY_LIMIT = Number(process.env.HISTORY_LIMIT || 200);

const DATA_DIR = path.join(__dirname, "data");
const HISTORY_FILE = path.join(DATA_DIR, "history.json");

// ===============================
// INIT FOLDER DATA
// ===============================
if (!fs.existsSync(DATA_DIR)) {
  fs.mkdirSync(DATA_DIR, { recursive: true });
}

if (!fs.existsSync(HISTORY_FILE)) {
  fs.writeFileSync(HISTORY_FILE, JSON.stringify([], null, 2));
}

// ===============================
// HELPER FILE HISTORY
// ===============================
function loadHistory() {
  try {
    const raw = fs.readFileSync(HISTORY_FILE, "utf8");
    return JSON.parse(raw);
  } catch (error) {
    console.error("Gagal membaca history.json:", error.message);
    return [];
  }
}

function saveHistory(history) {
  try {
    fs.writeFileSync(HISTORY_FILE, JSON.stringify(history, null, 2));
  } catch (error) {
    console.error("Gagal menyimpan history.json:", error.message);
  }
}

// ===============================
// EXPRESS + SOCKET.IO
// ===============================
const app = express();
const server = http.createServer(app);

app.use(cors());
app.use(express.json());
app.use(express.static("public"));

const io = new Server(server, {
  cors: {
    origin: "*",
  },
});

// ===============================
// STATE SEMENTARA
// ===============================
const devices = {};
let leakHistory = loadHistory();

// Untuk mendeteksi transisi dari aman/warning ke bahaya
const lastDangerState = {};

// ===============================
// MQTT TOPICS
// ===============================
const TOPIC_ALL_DATA = "gas/+/data";
const TOPIC_ALL_STATUS = "gas/+/status";

function topicControl(deviceId) {
  return `gas/${deviceId}/control`;
}

// ===============================
// MQTT CLIENT
// ===============================
const mqttClient = mqtt.connect(MQTT_URL, {
  clientId: `backend-gas-${Math.random().toString(16).slice(2)}`,
  reconnectPeriod: 3000,
  clean: true,
});

mqttClient.on("connect", () => {
  console.log("MQTT connected:", MQTT_URL);

  mqttClient.subscribe(TOPIC_ALL_DATA, (err) => {
    if (err) {
      console.error("Gagal subscribe data:", err.message);
      return;
    }

    console.log("Subscribed:", TOPIC_ALL_DATA);
  });

  mqttClient.subscribe(TOPIC_ALL_STATUS, (err) => {
    if (err) {
      console.error("Gagal subscribe status:", err.message);
      return;
    }

    console.log("Subscribed:", TOPIC_ALL_STATUS);
  });
});

mqttClient.on("reconnect", () => {
  console.log("MQTT reconnecting...");
});

mqttClient.on("error", (err) => {
  console.error("MQTT error:", err.message);
});

mqttClient.on("offline", () => {
  console.log("MQTT offline");
});

// ===============================
// PARSE TOPIC
// Contoh:
// gas/device001/data
// gas/device001/status
// ===============================
function parseTopic(topic) {
  const parts = topic.split("/");

  return {
    prefix: parts[0],
    deviceId: parts[1],
    type: parts[2],
  };
}

function normalizeStatus(status) {
  if (!status) return "UNKNOWN";

  return String(status)
    .trim()
    .replace("!", "")
    .toUpperCase();
}

function isDangerStatus(status) {
  const clean = normalizeStatus(status);
  return clean === "BAHAYA" || clean === "BOCOR" || clean === "DANGER";
}

async function saveSensorLog(data){

  try{

    await db.execute(
      `
      INSERT INTO sensor_logs
      (
        device_id,
        gas,
        temperature,
        humidity,
        status,
        fan,
        lamp,
        mode
      )
      VALUES (?, ?, ?, ?, ?, ?, ?, ?)
      `,
      [
        data.device_id,
        data.gas,
        data.temperature,
        data.humidity,
        data.status,
        data.fan,
        data.lamp,
        data.mode
      ]
    );

  }catch(err){

    console.error(err);

  }

}

// ===============================
// HANDLE DATA SENSOR DARI ESP32
// ===============================
async function handleSensorData(topic, payload) {
  const { deviceId } = parseTopic(topic);

  const now = new Date();

  const status = normalizeStatus(payload.status);
  const gasValue = Number(payload.gas || 0);

  const data = {
    device_id: payload.device_id || deviceId || DEFAULT_DEVICE_ID,
    gas: gasValue,
    temperature: Number(payload.temperature || payload.suhu || 0),
    humidity: Number(payload.humidity || payload.hum || 0),
    status,
    threshold_warning: Number(payload.threshold_warning || 0),
    threshold_danger: Number(payload.threshold_danger || 0),
    warning_duration: Number(payload.warning_duration || 0),
    fan: Boolean(payload.fan),
    lamp: Boolean(payload.lamp),
    mode: payload.mode || "auto",
    updated_at: now.toISOString(),
    updated_at_local: now.toLocaleString("id-ID", {
      timeZone: "Asia/Jakarta",
    }),
  };

  devices[data.device_id] = data;
  await saveSensorLog(data);

  // Kirim realtime ke aplikasi
  io.emit("gas:update", data);
  io.emit(`gas:update:${data.device_id}`, data);

  const dangerNow = isDangerStatus(data.status);
  const dangerBefore = Boolean(lastDangerState[data.device_id]);

  // Riwayat kebocoran disimpan hanya saat status berubah menjadi BAHAYA
  if (dangerNow && !dangerBefore) {
    const log = {
      id: Date.now(),
      device_id: data.device_id,
      gas: data.gas,
      temperature: data.temperature,
      humidity: data.humidity,
      status: data.status,
      threshold_warning: data.threshold_warning,
      threshold_danger: data.threshold_danger,
      warning_duration: data.warning_duration,
      fan: data.fan,
      lamp: data.lamp,
      mode: data.mode,
      time: now.toISOString(),
      time_local: now.toLocaleString("id-ID", {
        timeZone: "Asia/Jakarta",
      }),
    };

    leakHistory.unshift(log);
    leakHistory = leakHistory.slice(0, HISTORY_LIMIT);

    saveHistory(leakHistory);

    await saveLeakHistory(log);
    sendWhatsappAlert(log).catch(err=>{
      console.error("WA Error:", err.message);
    });

    io.emit("gas:leak", log);
    io.emit(`gas:leak:${data.device_id}`, log);

    console.log("Riwayat kebocoran tersimpan:", log);
  }

  lastDangerState[data.device_id] = dangerNow;

  console.log("Data sensor:", data);
}

// ===============================
// HANDLE STATUS DEVICE
// ===============================
function handleDeviceStatus(topic, payload) {
  const { deviceId } = parseTopic(topic);

  const status = {
    device_id: payload.device_id || deviceId || DEFAULT_DEVICE_ID,
    status: payload.status || "unknown",
    ip: payload.ip || null,
    updated_at: new Date().toISOString(),
  };

  io.emit("device:status", status);
  io.emit(`device:status:${status.device_id}`, status);

  console.log("Status device:", status);
}

async function saveLeakHistory(log){

  await db.execute(
    `
    INSERT INTO leak_history
    (
      device_id,
      gas,
      temperature,
      humidity,
      status,
      fan,
      lamp,
      mode
    )
    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    `,
    [
      log.device_id,
      log.gas,
      log.temperature,
      log.humidity,
      log.status,
      log.fan,
      log.lamp,
      log.mode
    ]
  );

}

async function sendWhatsappAlert(log) {

  try {

    const message = `
🚨 PERINGATAN KEBOCORAN GAS

Device : ${log.device_id}
Status : ${log.status}
Gas : ${log.gas}
Suhu : ${log.temperature}°C
Kelembapan : ${log.humidity}%

Waktu :
${log.time_local}
`;

    await axios.post(
      "https://api.fonnte.com/send",
      {
        target: process.env.WHATSAPP_TARGET,
        message
      },
      {
        headers:{
          Authorization: process.env.FONNTE_TOKEN
        },
        timeout: 5000
      }
    );

    console.log("WhatsApp berhasil dikirim");

  } catch (err) {

    console.error(
      "Gagal kirim WhatsApp:",
      err.response?.data || err.message
    );

  }

}

// ===============================
// MQTT MESSAGE
// ===============================
mqttClient.on("message", (topic, message) => {
  try {
    const text = message.toString();
    const payload = JSON.parse(text);
    const { type } = parseTopic(topic);

    if (type === "data") {
      handleSensorData(topic, payload);
      return;
    }

    if (type === "status") {
      handleDeviceStatus(topic, payload);
      return;
    }
  } catch (error) {
    console.error("Payload MQTT tidak valid:", {
      topic,
      message: message.toString(),
      error: error.message,
    });
  }
});

// ===============================
// API ROUTES
// ===============================
app.get("/", (req, res) => {
  res.json({
    message: "Gas Monitoring Backend running",
    mqtt_url: MQTT_URL,
    default_device_id: DEFAULT_DEVICE_ID,
    endpoints: {
      current: "/api/current",
      currentByDevice: "/api/devices/:deviceId/current",
      history: "/api/history",
      control: "/api/control",
    },
  });
});

app.get("/api/current", (req, res) => {
  const current = devices[DEFAULT_DEVICE_ID] || null;

  res.json({
    success: true,
    data: current,
  });
});

app.get("/api/devices", (req, res) => {
  res.json({
    success: true,
    data: Object.values(devices),
  });
});

app.get("/api/devices/:deviceId/current", (req, res) => {
  const { deviceId } = req.params;

  res.json({
    success: true,
    data: devices[deviceId] || null,
  });
});

app.get("/api/history", (req, res) => {
  const limit = Number(req.query.limit || HISTORY_LIMIT);
  const deviceId = req.query.device_id;

  let data = leakHistory;

  if (deviceId) {
    data = data.filter((item) => item.device_id === deviceId);
  }

  res.json({
    success: true,
    total: data.length,
    data: data.slice(0, limit),
  });
});

app.delete("/api/history", (req, res) => {
  leakHistory = [];
  saveHistory(leakHistory);

  io.emit("history:clear");

  res.json({
    success: true,
    message: "History berhasil dihapus",
  });
});

// ===============================
// KONTROL KIPAS / LAMPU
// Body contoh:
// {
//   "device_id": "device001",
//   "mode": "manual",
//   "fan": true,
//   "lamp": false
// }
// ===============================
app.post("/api/control", (req, res) => {
  const deviceId = req.body.device_id || DEFAULT_DEVICE_ID;

  const command = {};

  if (req.body.mode !== undefined) {
    if (!["auto", "manual"].includes(req.body.mode)) {
      return res.status(400).json({
        success: false,
        message: "Mode hanya boleh auto atau manual",
      });
    }

    command.mode = req.body.mode;
  }

  if (req.body.fan !== undefined) {
    command.fan = Boolean(req.body.fan);
  }

  if (req.body.lamp !== undefined) {
    command.lamp = Boolean(req.body.lamp);
  }

  if (Object.keys(command).length === 0) {
    return res.status(400).json({
      success: false,
      message: "Body control kosong. Kirim mode, fan, atau lamp.",
    });
  }

  const topic = topicControl(deviceId);

  mqttClient.publish(topic, JSON.stringify(command), {}, (err) => {
    if (err) {
      return res.status(500).json({
        success: false,
        message: "Gagal mengirim control ke MQTT",
        error: err.message,
      });
    }

    // Update state supaya dashboard langsung terasa responsif
    if (devices[deviceId]) {
      devices[deviceId] = {
        ...devices[deviceId],
        ...command,
        updated_at: new Date().toISOString(),
      };
    }

    io.emit("control:update", {
      device_id: deviceId,
      ...command,
    });

    io.emit(`control:update:${deviceId}`, {
      device_id: deviceId,
      ...command,
    });

    res.json({
      success: true,
      message: "Control berhasil dikirim ke ESP32",
      topic,
      data: command,
    });
  });
});

app.get("/api/chart", async (req,res)=>{

  const [rows] = await db.execute(`
    SELECT
      gas,
      temperature,
      humidity,
      created_at
    FROM sensor_logs
    ORDER BY id DESC
    LIMIT 100
  `);

  res.json({
    success:true,
    data: rows.reverse()
  });

});

// ===============================
// SOCKET.IO
// ===============================
io.on("connection", (socket) => {
  console.log("Aplikasi/dashboard connected:", socket.id);

  socket.emit("devices:init", Object.values(devices));
  socket.emit("history:init", leakHistory);

  socket.on("control:send", (payload) => {
    const deviceId = payload.device_id || DEFAULT_DEVICE_ID;

    const command = {};

    if (payload.mode !== undefined && ["auto", "manual"].includes(payload.mode)) {
      command.mode = payload.mode;
    }

    if (payload.fan !== undefined) {
      command.fan = Boolean(payload.fan);
    }

    if (payload.lamp !== undefined) {
      command.lamp = Boolean(payload.lamp);
    }

    if (Object.keys(command).length === 0) {
      socket.emit("control:error", {
        message: "Command kosong atau tidak valid",
      });
      return;
    }

    mqttClient.publish(topicControl(deviceId), JSON.stringify(command), {}, (err) => {
      if (err) {
        socket.emit("control:error", {
          message: "Gagal mengirim control",
          error: err.message,
        });
        return;
      }

      io.emit("control:update", {
        device_id: deviceId,
        ...command,
      });
    });
  });

  socket.on("disconnect", () => {
    console.log("Aplikasi/dashboard disconnected:", socket.id);
  });
});

// ===============================
// RUN SERVER
// ===============================
server.listen(PORT, "0.0.0.0", () => {
  console.log(`Backend running on http://localhost:${PORT}`);
  console.log(`MQTT URL: ${MQTT_URL}`);
});