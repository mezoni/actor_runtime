import 'dart:io';

Future<void> main(List<String> args) async {
  final testFiles = <String>[
    'test/extensions/isolate_actor_test.dart',
    'test/extensions/isolate_worker_test.dart',
    //'test/extensions/remote_test.dart',
    //'test/extensions/remote_node_test.dart',
    //'test/extensions/websocket_transport_test.dart',
    //'test/extensions/in_memory_transport_test.dart',
  ];

  if (testFiles.isEmpty) {
    stderr.writeln('Список testFiles пуст!');
    exitCode = 1;
    return;
  }

  var round = 0;

  while (true) {
    round++;
    stdout.writeln('=== Круг #$round ===');

    for (final file in testFiles) {
      stdout.write('  -> $file ... ');

      final result = await Process.run(
        'dart',
        ['test', file],
        runInShell: true,
      );

      if (result.exitCode != 0) {
        stdout.writeln('FAIL (exitCode: ${result.exitCode})');
        stderr.writeln('\n========================================');
        stderr.writeln('УПАЛ ФАЙЛ: $file (на круге #$round)');
        stderr.writeln('EXIT CODE: ${result.exitCode}');
        stderr.writeln('--- STDOUT ---');
        stderr.writeln(result.stdout);
        stderr.writeln('--- STDERR ---');
        stderr.writeln(result.stderr);
        stderr.writeln('========================================');
        exitCode = result.exitCode;
        return;
      }

      stdout.writeln('OK');
    }
  }
}
