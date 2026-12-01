import 'package:flutter/material.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:hnd_viewer/src/viewer_page.dart';

void main() {
  testWidgets('phone layout prioritizes preview and hides advanced controls', (tester) async {
    await tester.binding.setSurfaceSize(const Size(393, 852));
    addTearDown(() => tester.binding.setSurfaceSize(null));
    await tester.pumpWidget(const MaterialApp(home: ViewerPage()));
    expect(find.text('Connect'), findsOneWidget);
    expect(find.text('Controls'), findsOneWidget);
    expect(find.text('Brightness'), findsNothing);
    await tester.tap(find.text('Controls'));
    await tester.pumpAndSettle();
    expect(find.text('Brightness'), findsOneWidget);
  });

  testWidgets('viewer renders in the disconnected state', (tester) async {
    await tester.pumpWidget(const MaterialApp(home: ViewerPage()));
    expect(find.text('Connect'), findsOneWidget);
    expect(find.text('Disconnected'), findsOneWidget);
    expect(find.text('No video — connect to the camera'), findsOneWidget);
  });
}
