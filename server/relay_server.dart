import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:math';

/// Zero-dependency pure-Dart WebSocket relay server for FourDrop distance play.
/// Supports 30-second reconnect grace periods & explicit leave notifications.
class _Room {
  final String code;
  WebSocket? host;
  WebSocket? guest;
  String hostName = 'Player 1';
  String guestName = 'Player 2';
  DateTime lastActivity = DateTime.now();

  Timer? hostGraceTimer;
  Timer? guestGraceTimer;
  bool hostIntentionalLeave = false;
  bool guestIntentionalLeave = false;

  _Room(this.code);
}

const _alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const _maxPayload = 2048;
const _reconnectGraceSeconds = 30;

final Map<String, _Room> _rooms = {};
final Random _rng = Random.secure();

String _newCode() {
  String code;
  do {
    code = List.generate(6, (_) => _alphabet[_rng.nextInt(_alphabet.length)]).join();
  } while (_rooms.containsKey(code));
  return code;
}

void _send(WebSocket? ws, Map<String, dynamic> msg) {
  if (ws == null || ws.readyState != WebSocket.open) return;
  try {
    ws.add(jsonEncode(msg));
  } catch (_) {}
}

Future<void> main() async {
  final port = int.tryParse(Platform.environment['PORT'] ?? '') ?? 8080;
  final server = await HttpServer.bind(InternetAddress.anyIPv4, port);
  stdout.writeln('FourDrop Relay Server listening on port $port (/ws, /health)');

  Stream.periodic(const Duration(minutes: 5)).listen((_) {
    final cutoff = DateTime.now().subtract(const Duration(minutes: 30));
    _rooms.removeWhere((_, room) {
      final stale = room.host == null &&
          room.guest == null &&
          room.hostGraceTimer == null &&
          room.guestGraceTimer == null &&
          room.lastActivity.isBefore(cutoff);
      return stale;
    });
  });

  await for (final req in server) {
    if (req.uri.path == '/health') {
      req.response
        ..statusCode = HttpStatus.ok
        ..headers.contentType = ContentType.json
        ..write(jsonEncode({'ok': true, 'rooms': _rooms.length}));
      await req.response.close();
      continue;
    }

    if (req.uri.path != '/ws' || !WebSocketTransformer.isUpgradeRequest(req)) {
      req.response.statusCode = HttpStatus.notFound;
      await req.response.close();
      continue;
    }

    final ws = await WebSocketTransformer.upgrade(req);
    _handleSocket(ws);
  }
}

void _handleSocket(WebSocket ws) {
  _Room? room;
  bool isHost = false;
  bool explicitLeave = false;

  ws.listen(
    (raw) {
      if (raw is! String || raw.length > _maxPayload) return;
      Map<String, dynamic> msg;
      try {
        final decoded = jsonDecode(raw);
        if (decoded is! Map<String, dynamic>) return;
        msg = decoded;
      } catch (_) {
        return;
      }

      final type = msg['t'];
      if (type == 'ping') {
        _send(ws, {'t': 'pong', 'ts': msg['ts']});
        return;
      }

      if (room == null) {
        if (type == 'create_room') {
          final code = _newCode();
          room = _Room(code)
            ..host = ws
            ..hostName = _cleanName(msg['name'], 'Player 1');
          isHost = true;
          _rooms[code] = room!;
          _send(ws, {'t': 'room_created', 'room': code});
        } else if (type == 'join_room') {
          final code = '${msg['room'] ?? ''}'.trim().toUpperCase().replaceAll('-', '');
          final target = _rooms[code];
          if (target == null) {
            _send(ws, {'t': 'error', 'message': 'Room $code not found.'});
            return;
          }
          if (target.guest != null) {
            _send(ws, {'t': 'error', 'message': 'Room $code is already full.'});
            return;
          }
          room = target
            ..guest = ws
            ..guestName = _cleanName(msg['name'], 'Player 2')
            ..lastActivity = DateTime.now();
          isHost = false;

          _send(room!.host, {
            't': 'match_start',
            'opponentName': room!.guestName,
          });
          _send(room!.guest, {
            't': 'match_start',
            'opponentName': room!.hostName,
          });
        } else if (type == 'resume_room') {
          final code = '${msg['room'] ?? ''}'.trim().toUpperCase().replaceAll('-', '');
          final role = '${msg['role'] ?? ''}';
          final target = _rooms[code];
          if (target == null) {
            _send(ws, {'t': 'error', 'message': 'Room expired.'});
            return;
          }
          room = target;
          isHost = role == 'host';
          room!.lastActivity = DateTime.now();

          if (isHost) {
            room!.hostGraceTimer?.cancel();
            room!.hostGraceTimer = null;
            room!.hostIntentionalLeave = false;
            room!.host = ws;
            _send(room!.guest, {'t': 'peer_reconnected'});
          } else {
            room!.guestGraceTimer?.cancel();
            room!.guestGraceTimer = null;
            room!.guestIntentionalLeave = false;
            room!.guest = ws;
            _send(room!.host, {'t': 'peer_reconnected'});
          }
          _send(ws, {'t': 'room_resumed'});
        }
        return;
      }

      room!.lastActivity = DateTime.now();

      if (type == 'leave_game') {
        explicitLeave = true;
        final peer = isHost ? room!.guest : room!.host;
        if (isHost) {
          room!.hostIntentionalLeave = true;
          room!.hostGraceTimer?.cancel();
          room!.hostGraceTimer = null;
          room!.host = null;
        } else {
          room!.guestIntentionalLeave = true;
          room!.guestGraceTimer?.cancel();
          room!.guestGraceTimer = null;
          room!.guest = null;
        }
        _send(peer, {'t': 'peer_left'});
        if (room!.host == null && room!.guest == null) {
          _rooms.remove(room!.code);
        }
        return;
      }

      const allowed = {'slide', 'move_ok', 'react', 'rematch_req', 'rematch_start'};
      if (!allowed.contains(type)) return;
      final peer = isHost ? room!.guest : room!.host;
      _send(peer, msg);
    },
    onDone: () {
      final r = room;
      if (r == null || explicitLeave) return;

      if (isHost) {
        if (r.host != ws) return; // Stale socket closed after resume_room already replaced it
        r.host = null;
        if (r.hostIntentionalLeave) return;
        final peer = r.guest;
        if (peer == null) {
          _rooms.remove(r.code);
          return;
        }
        r.hostGraceTimer?.cancel();
        var left = _reconnectGraceSeconds;
        _send(peer, {'t': 'peer_reconnecting', 'seconds': left});
        r.hostGraceTimer = Timer.periodic(const Duration(seconds: 1), (timer) {
          if (r.host != null || r.hostIntentionalLeave) {
            timer.cancel();
            r.hostGraceTimer = null;
            return;
          }
          left -= 1;
          if (left <= 0) {
            timer.cancel();
            r.hostGraceTimer = null;
            _send(r.guest, {'t': 'peer_reconnect_timeout'});
            if (r.guest == null) _rooms.remove(r.code);
            return;
          }
          _send(r.guest, {'t': 'peer_reconnecting', 'seconds': left});
        });
      } else {
        if (r.guest != ws) return; // Stale socket closed after resume_room already replaced it
        r.guest = null;
        if (r.guestIntentionalLeave) return;
        final peer = r.host;
        if (peer == null) {
          _rooms.remove(r.code);
          return;
        }
        r.guestGraceTimer?.cancel();
        var left = _reconnectGraceSeconds;
        _send(peer, {'t': 'peer_reconnecting', 'seconds': left});
        r.guestGraceTimer = Timer.periodic(const Duration(seconds: 1), (timer) {
          if (r.guest != null || r.guestIntentionalLeave) {
            timer.cancel();
            r.guestGraceTimer = null;
            return;
          }
          left -= 1;
          if (left <= 0) {
            timer.cancel();
            r.guestGraceTimer = null;
            _send(r.host, {'t': 'peer_reconnect_timeout'});
            if (r.host == null) _rooms.remove(r.code);
            return;
          }
          _send(r.host, {'t': 'peer_reconnecting', 'seconds': left});
        });
      }
    },
  );
}

String _cleanName(Object? raw, String fallback) {
  final s = '${raw ?? ''}'.trim();
  if (s.isEmpty) return fallback;
  return s.length > 18 ? s.substring(0, 18) : s;
}
