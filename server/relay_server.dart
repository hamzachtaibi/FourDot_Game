import 'dart:convert';
import 'dart:io';
import 'dart:math';

/// Zero-dependency pure-Dart WebSocket relay server for FourDrop distance play.
/// Run locally:  dart run server/relay_server.dart
/// Deploy free:  See REMOTE_SERVER_SETUP.md (Fly.io, Render, Railway, or Docker).
class _Room {
  final String code;
  WebSocket? host;
  WebSocket? guest;
  String hostName = 'Player 1';
  String guestName = 'Player 2';
  DateTime lastActivity = DateTime.now();

  _Room(this.code);
}

const _alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const _maxPayload = 2048;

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

  // Garbage-collect idle rooms every 5 minutes
  Stream.periodic(const Duration(minutes: 5)).listen((_) {
    final cutoff = DateTime.now().subtract(const Duration(minutes: 30));
    _rooms.removeWhere((_, room) => room.lastActivity.isBefore(cutoff));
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
        }
        return;
      }

      // Forward strictly allowed gameplay messages to the peer in the same room
      const allowed = {'slide', 'move_ok', 'react', 'rematch_req', 'rematch_start'};
      if (!allowed.contains(type)) return;
      room!.lastActivity = DateTime.now();
      final peer = isHost ? room!.guest : room!.host;
      _send(peer, msg);
    },
    onDone: () {
      if (room == null) return;
      final peer = isHost ? room!.guest : room!.host;
      _send(peer, {'t': 'peer_disconnected'});
      if (isHost) {
        room!.host = null;
      } else {
        room!.guest = null;
      }
      if (room!.host == null && room!.guest == null) {
        _rooms.remove(room!.code);
      }
    },
  );
}

String _cleanName(Object? raw, String fallback) {
  final s = '${raw ?? ''}'.trim();
  if (s.isEmpty) return fallback;
  return s.length > 18 ? s.substring(0, 18) : s;
}
