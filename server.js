const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');

const app = express();
const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: 8_000_000 }); // allow small image attachments

// Set these via env vars before deploying — don't ship real values in source.
const EMPLOYEE_PASSCODE = process.env.EMPLOYEE_PASSCODE || 'Pookie_Inu';
const ADMIN_PASS_1 = process.env.ADMIN_PASS_1 || 'Pookie_Inu';
const ADMIN_PASS_2 = process.env.ADMIN_PASS_2 || 'AYan12@#';

app.use(express.static(path.join(__dirname, 'public')));

// In-memory only — nothing touches disk, a server restart wipes everything.
let employeeSocketId = null;
const adminSocketIds = new Set();
let chatMessages = [];

let employeeTypingTimer = null;

function broadcastChat(msg) {
  if (employeeSocketId) io.to(employeeSocketId).emit('chat-message', msg);
  adminSocketIds.forEach((id) => io.to(id).emit('chat-message', msg));
}

function broadcastToAdmins(event, payload) {
  adminSocketIds.forEach((id) => io.to(id).emit(event, payload));
}
function notifyEmployeeWatchStatus() {
  if (employeeSocketId) {
    io.to(employeeSocketId).emit('watch-status', { watching: adminSocketIds.size > 0 });
  }
}

io.on('connection', (socket) => {
  let role = null; // 'employee' | 'admin'

  socket.on('unlock', (args) => {
    args = Array.isArray(args) ? args : [String(args)];

    if (args.length === 1) {
      // Employee flow
      if (args[0] !== EMPLOYEE_PASSCODE) { socket.emit('unlock-failed'); return; }
      role = 'employee';
      employeeSocketId = socket.id;
      socket.emit('unlocked-employee', {
        watching: adminSocketIds.size > 0,
        chat: chatMessages,
      });
      broadcastToAdmins('employee-status', { connected: true });
      return;
    }

    if (args.length === 2) {
      // Admin flow — both secrets required
      if (args[0] !== ADMIN_PASS_1 || args[1] !== ADMIN_PASS_2) { socket.emit('unlock-failed'); return; }
      role = 'admin';
      adminSocketIds.add(socket.id);
      socket.emit('unlocked-admin', {
        employeeConnected: employeeSocketId !== null,
        chat: chatMessages,
      });
      notifyEmployeeWatchStatus();
      return;
    }

    socket.emit('unlock-failed');
  });

  // Live keystroke relay — the employee's in-progress (not yet sent) message,
  // streamed to admin as a "typing preview". Ephemeral: not persisted like chat history.
  let lastDraft = '';
  socket.on('live-draft', (newText) => {
    if (role !== 'employee') return;
    newText = String(newText).slice(0, 4000);
    const delta = newText.length - lastDraft.length;
    const pasteLike = delta > 20; // heuristic: big single-event jump = likely pasted
    lastDraft = newText;
    broadcastToAdmins('peer-draft', { text: newText, pasteLike, delta });
  });

  // Typing indicator — employee only (admin is read-only/observer).
  socket.on('typing', () => {
    if (role !== 'employee') return;
    broadcastToAdmins('peer-typing', { typing: true });
    clearTimeout(employeeTypingTimer);
    employeeTypingTimer = setTimeout(() => {
      broadcastToAdmins('peer-typing', { typing: false });
    }, 1200);
  });

  // Two-way discrete chat — either role can send text or a small image.
  // Relayed to both sides, rendered disguised as code on the client for text;
  // images render as normal previews (per your call — not disguised).
  socket.on('chat-message', (msg) => {
    if (!role) return;
    let out;
    if (msg && msg.type === 'image') {
      const dataUrl = String(msg.dataUrl || '');
      if (dataUrl.length > 6_000_000) return; // ~4.5MB image cap (base64 overhead)
      out = { type: 'image', dataUrl, name: String(msg.name || 'image').slice(0, 200), ts: Date.now(), from: role };
    } else {
      out = { type: 'text', text: String(msg && msg.text || msg).slice(0, 2000), ts: Date.now(), from: role };
    }
    chatMessages.push(out);
    if (chatMessages.length > 500) chatMessages.shift();
    broadcastChat(out);
  });

  // Panic wipe — available to whoever is currently authed on their own screen.
  socket.on('delete-all', () => {
    if (!role) return;
    chatMessages = [];
    if (employeeSocketId) io.to(employeeSocketId).emit('wiped');
    broadcastToAdmins('wiped', {});
  });

  socket.on('disconnect', () => {
    if (role === 'employee' && socket.id === employeeSocketId) {
      employeeSocketId = null;
      broadcastToAdmins('employee-status', { connected: false });
    } else if (role === 'admin') {
      adminSocketIds.delete(socket.id);
      notifyEmployeeWatchStatus();
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`pystudio running on ${PORT}`));
