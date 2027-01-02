import 'dart:async';
import 'dart:convert';
import 'dart:io';

Future<void> main() async {
  final templateFile = File('tool/README.in.md');
  if (!templateFile.existsSync()) {
    stderr.writeln('Error: ${templateFile.path} not found');
    exitCode = 1;
    return;
  }

  final template = await templateFile.readAsString();
  final pattern = RegExp(r'\{\{example:([^\}]+)\}\}');
  final matches = pattern.allMatches(template).toList();
  final rendered = <String, String>{};
  for (final match in matches) {
    final rawPath = match.group(1)!.trim();
    if (rendered.containsKey(rawPath)) {
      continue;
    }

    final file = File(rawPath);
    if (!file.existsSync()) {
      stderr.writeln('Error: File not found: $rawPath');
      exitCode = 1;
      return;
    }

    stdout.writeln('Running $rawPath...');
    final source = (await file.readAsString()).trimRight();
    final output = await _runDartFile(file.path);
    final url = 'https://github.com/mezoni/actor_runtime/blob/main/$rawPath';
    rendered[rawPath] = [
      '[$rawPath]($url)',
      '',
      '```dart',
      source,
      '```',
      '',
      'Output:',
      '',
      '```txt',
      output.trimRight(),
      '```',
    ].join('\n');
  }

  final result = template.replaceAllMapped(pattern, (match) {
    final rawPath = match.group(1)!.trim();
    return rendered[rawPath]!;
  });

  await File('README.md').writeAsString(result);
  stdout.writeln('Generated README.md');
}

Future<String> _runDartFile(String filePath) async {
  final process = await Process.start(
    Platform.resolvedExecutable,
    ['run', filePath],
  );

  final buffer = StringBuffer();
  final done = Completer<void>();
  var openStreams = 2;

  void onData(List<int> data) {
    buffer.write(utf8.decode(data, allowMalformed: true));
  }

  void onDone() {
    if (--openStreams == 0 && !done.isCompleted) {
      done.complete();
    }
  }

  process.stdout.listen(onData, onDone: onDone);
  process.stderr.listen(onData, onDone: onDone);
  final code = await process.exitCode;
  await done.future;
  if (code != 0) {
    stderr.writeln('Warning: $filePath exited with code $code');
  }

  return buffer.toString();
}
