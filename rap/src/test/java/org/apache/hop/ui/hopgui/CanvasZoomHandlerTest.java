/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.ui.hopgui;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import org.apache.hop.ui.core.PropsUi;
import org.eclipse.rap.json.JsonObject;
import org.eclipse.swt.events.MouseEvent;
import org.eclipse.swt.widgets.Canvas;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

class CanvasZoomHandlerTest {

  private final RecordingZoomable zoomable = new RecordingZoomable();
  private final Canvas canvas = mock(Canvas.class);
  private final PropsUi props = mock(PropsUi.class);
  private MockedStatic<PropsUi> propsUi;

  @BeforeEach
  void setUp() {
    propsUi = mockStatic(PropsUi.class);
    propsUi.when(PropsUi::getInstance).thenReturn(props);
  }

  @AfterEach
  void tearDown() {
    propsUi.close();
  }

  @Test
  void wheelZoomsInAndOut() {
    CanvasZoomHandler.handleZoom(canvas, zoomable, wheel(1));
    CanvasZoomHandler.handleZoom(canvas, zoomable, wheel(-1));

    assertEquals(List.of("in 10,20", "out 10,20"), zoomable.calls);
  }

  /** Issue #10153: the option was only checked in the desktop GUI. */
  @Test
  void wheelIsIgnoredWhenZoomScrollingIsDisabled() {
    when(props.isZoomScrollingDisabled()).thenReturn(true);

    CanvasZoomHandler.handleZoom(canvas, zoomable, wheel(1));
    CanvasZoomHandler.handleZoom(canvas, zoomable, wheel(-1));

    assertEquals(List.of(), zoomable.calls);
  }

  private static JsonObject wheel(int count) {
    return new JsonObject().add("count", count).add("x", 10).add("y", 20);
  }

  private static class RecordingZoomable implements CanvasZoomHandler.IZoomable {
    final List<String> calls = new ArrayList<>();

    @Override
    public void zoomIn(MouseEvent mouseEvent) {
      calls.add("in " + mouseEvent.x + "," + mouseEvent.y);
    }

    @Override
    public void zoomOut(MouseEvent mouseEvent) {
      calls.add("out " + mouseEvent.x + "," + mouseEvent.y);
    }
  }
}
