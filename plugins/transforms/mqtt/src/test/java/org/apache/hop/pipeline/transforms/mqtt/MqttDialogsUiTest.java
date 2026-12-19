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

package org.apache.hop.pipeline.transforms.mqtt;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Stream;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.gui.plugin.GuiRegistry;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.RowMeta;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.apache.hop.metadata.serializer.xml.XmlMetadataUtil;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.mqtt.publisher.MQTTPublisherDialog;
import org.apache.hop.pipeline.transforms.mqtt.publisher.MQTTPublisherMeta;
import org.apache.hop.pipeline.transforms.mqtt.ssl.MqttSslSettings;
import org.apache.hop.pipeline.transforms.mqtt.subscriber.MQTTSubscriberDialog;
import org.apache.hop.pipeline.transforms.mqtt.subscriber.MQTTSubscriberMeta;
import org.apache.hop.ui.core.widget.ComboVar;
import org.apache.hop.ui.testing.SwtBotTestBase;
import org.eclipse.swt.SWT;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Event;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.Text;
import org.eclipse.swtbot.swt.finder.SWTBot;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.w3c.dom.Node;

/** SWTBot coverage for the MQTT Publisher and Subscriber dialogs, TLS tab included. */
@Tag("uitest")
class MqttDialogsUiTest extends SwtBotTestBase {

  private static final AtomicReference<BaseMqttDialog> openDialog = new AtomicReference<>();
  private static final AtomicReference<String> openTitle = new AtomicReference<>();

  /**
   * The unit-test JVM does not always run the {@code GuiPluginType} scan, so register the annotated
   * fields the way that scan does: those of the superclasses under the name of the class itself.
   */
  @BeforeAll
  static void registerMetaWidgets() throws Exception {
    HopClientEnvironment.init();
    register(MQTTPublisherMeta.class, BaseMqttMeta.GUI_PLUGIN_ELEMENT_PARENT_ID);
    register(MQTTSubscriberMeta.class, BaseMqttMeta.GUI_PLUGIN_ELEMENT_PARENT_ID);
    register(MqttSslSettings.class, MqttSslSettings.GUI_PLUGIN_ELEMENT_PARENT_ID);
  }

  private static void register(Class<?> metaClass, String parentId) {
    GuiRegistry registry = GuiRegistry.getInstance();
    if (registry.findGuiElements(metaClass.getName(), parentId) != null) {
      return;
    }
    for (Class<?> c = metaClass; c != null; c = c.getSuperclass()) {
      for (Field field : c.getDeclaredFields()) {
        GuiWidgetElement element = field.getAnnotation(GuiWidgetElement.class);
        if (element != null) {
          registry.addGuiWidgetElement(metaClass.getName(), element, field);
        }
      }
    }
  }

  static Stream<Arguments> transforms() throws Exception {
    MQTTPublisherMeta freshPublisher = new MQTTPublisherMeta();
    freshPublisher.setDefault();
    MQTTSubscriberMeta freshSubscriber = new MQTTSubscriberMeta();
    freshSubscriber.setDefault();

    MQTTPublisherMeta legacyPublisher = new MQTTPublisherMeta();
    legacyPublisher.loadXml(legacy("/mqtt-publisher-legacy.xml"), new MemoryMetadataProvider());
    MQTTSubscriberMeta legacySubscriber = new MQTTSubscriberMeta();
    legacySubscriber.loadXml(legacy("/mqtt-subscriber-legacy.xml"), new MemoryMetadataProvider());

    return Stream.of(
        Arguments.of("a new publisher", freshPublisher),
        Arguments.of("a publisher of the external plugin", legacyPublisher),
        Arguments.of("a new subscriber", freshSubscriber),
        Arguments.of("a subscriber of the external plugin", legacySubscriber));
  }

  private static Node legacy(String resource) throws Exception {
    return XmlHandler.getSubNode(
        XmlHandler.loadXmlFile(MqttDialogsUiTest.class.getResourceAsStream(resource)),
        TransformMeta.XML_TAG);
  }

  /** OK without touching anything must store exactly what the transform had, and not flag it. */
  @ParameterizedTest(name = "{0}")
  @MethodSource("transforms")
  void okWithoutChangesKeepsEveryOption(String description, BaseMqttMeta<?, ?> meta)
      throws HopException {
    String expected = XmlMetadataUtil.serializeObjectToXml(meta);
    meta.setChanged(false);

    withDialog(meta, dialog -> clickButton(dialog, "System.Button.OK"));

    assertEquals(expected, XmlMetadataUtil.serializeObjectToXml(meta), description);
    assertFalse(meta.hasChanged(), "OK without edits must not mark " + description + " changed");
  }

  @Test
  void okStoresTheEditedPublisher() {
    MQTTPublisherMeta meta = new MQTTPublisherMeta();
    meta.setDefault();

    withDialog(
        meta,
        dialog -> {
          display.syncExec(
              () -> {
                setValue(BaseMqttMeta.WIDGET_BROKER, "ssl://broker:8883");
                setValue(BaseMqttMeta.WIDGET_CLIENT_ID, "hop");
                setValue(BaseMqttMeta.WIDGET_MQTT_VERSION, MqttVersion.MQTT_5.getDescription());
                setValue(BaseMqttMeta.WIDGET_QOS, "2");
                setChecked(BaseMqttMeta.WIDGET_REQUIRES_AUTH, true);
                setValue(BaseMqttMeta.WIDGET_USERNAME, "user");
                setValue(BaseMqttMeta.WIDGET_PASSWORD, "secret");
                setValue(MQTTPublisherMeta.WIDGET_FIELD, "message");
                setChecked(MQTTPublisherMeta.WIDGET_TOPIC_IS_FROM_FIELD, true);
                setValue(MQTTPublisherMeta.WIDGET_TOPIC, "topic");
                setSslValue(MqttSslSettings.WIDGET_CA_FILE, "/certs/ca.crt");
                setSslValue(MqttSslSettings.WIDGET_CERT_FILE, "/certs/client.crt");
                setSslValue(MqttSslSettings.WIDGET_KEY_FILE, "/certs/client.key");
                setSslValue(MqttSslSettings.WIDGET_KEY_FILE_PASSWORD, "key-secret");
              });
          clickButton(dialog, "System.Button.OK");
        });

    assertEquals("ssl://broker:8883", meta.getBroker());
    assertEquals("hop", meta.getClientId());
    assertEquals(MqttVersion.MQTT_5, meta.getMqttVersion());
    assertEquals("2", meta.getQos());
    assertTrue(meta.isRequiresAuth());
    assertEquals("user", meta.getUsername());
    assertEquals("secret", meta.getPassword());
    assertEquals("message", meta.getField());
    assertTrue(meta.isTopicIsFromField());
    assertEquals("topic", meta.getTopic());
    assertEquals("/certs/ca.crt", meta.getSsl().getCaFile());
    assertEquals("/certs/client.crt", meta.getSsl().getCertFile());
    assertEquals("/certs/client.key", meta.getSsl().getKeyFile());
    assertEquals("key-secret", meta.getSsl().getKeyFilePassword());
    assertTrue(meta.hasChanged(), "edits must mark the transform changed");
  }

  @Test
  void okStoresTheEditedSubscriber() {
    MQTTSubscriberMeta meta = new MQTTSubscriberMeta();
    meta.setDefault();

    withDialog(
        meta,
        dialog -> {
          display.syncExec(
              () -> {
                setValue(BaseMqttMeta.WIDGET_BROKER, "tcp://broker:1883");
                setValue(MQTTSubscriberMeta.WIDGET_TOPICS, "a/#, b/+");
                setValue(MQTTSubscriberMeta.WIDGET_MESSAGE_TYPE, "Integer");
                setValue(MQTTSubscriberMeta.WIDGET_KEEP_ALIVE, "20");
                setValue(MQTTSubscriberMeta.WIDGET_EXECUTE_FOR_DURATION, "5");
              });
          clickButton(dialog, "System.Button.OK");
        });

    assertEquals("tcp://broker:1883", meta.getBroker());
    assertEquals("a/#, b/+", meta.getTopics());
    assertEquals(List.of("a/#", "b/+"), meta.getTopicList());
    assertEquals("Integer", meta.getMessageType());
    assertEquals("20", meta.getKeepAliveInterval());
    assertEquals("5", meta.getExecuteForDuration());
    assertTrue(meta.hasChanged());
  }

  @Test
  void cancelLeavesTheTransformAlone() throws HopException {
    MQTTPublisherMeta meta = new MQTTPublisherMeta();
    meta.setDefault();
    meta.setBroker("tcp://broker:1883");
    String before = XmlMetadataUtil.serializeObjectToXml(meta);
    meta.setChanged(false);

    withDialog(
        meta,
        dialog -> {
          display.syncExec(
              () -> {
                setValue(BaseMqttMeta.WIDGET_BROKER, "tcp://other:1883");
                setSslValue(MqttSslSettings.WIDGET_CA_FILE, "/certs/ca.crt");
              });
          clickButton(dialog, "System.Button.Cancel");
        });

    assertEquals(before, XmlMetadataUtil.serializeObjectToXml(meta));
    assertFalse(meta.hasChanged(), "Cancel must restore the changed flag");
  }

  /** User name and password only apply with authentication, Java objects only to Serializable. */
  @Test
  void optionsFollowTheChoices() {
    MQTTSubscriberMeta meta = new MQTTSubscriberMeta();
    meta.setDefault();

    withDialog(
        meta,
        dialog -> {
          display.syncExec(
              () -> {
                assertFalse(isEnabled(BaseMqttMeta.WIDGET_USERNAME));
                assertFalse(isEnabled(BaseMqttMeta.WIDGET_PASSWORD));
                assertFalse(isEnabled(MQTTSubscriberMeta.WIDGET_READ_OBJECTS));

                setChecked(BaseMqttMeta.WIDGET_REQUIRES_AUTH, true);
                assertTrue(isEnabled(BaseMqttMeta.WIDGET_USERNAME));
                assertTrue(isEnabled(BaseMqttMeta.WIDGET_PASSWORD));

                setValue(
                    MQTTSubscriberMeta.WIDGET_MESSAGE_TYPE,
                    IValueMeta.getTypeDescription(IValueMeta.TYPE_SERIALIZABLE));
                assertTrue(isEnabled(MQTTSubscriberMeta.WIDGET_READ_OBJECTS));
              });
          clickButton(dialog, "System.Button.Cancel");
        });
  }

  /** The field combos list the input fields once they get focus, keeping what was typed. */
  @Test
  void fieldCombosListTheInputFields() {
    MQTTPublisherMeta meta = new MQTTPublisherMeta();
    meta.setDefault();
    meta.setField("typed");

    withDialog(
        meta,
        dialog -> {
          display.syncExec(
              () -> {
                Control control = widget(MQTTPublisherMeta.WIDGET_FIELD);
                Control focus =
                    control instanceof ComboVar comboVar ? comboVar.getCComboWidget() : control;
                focus.notifyListeners(SWT.FocusIn, new Event());
                assertArrayEquals(new String[] {"message", "topic"}, itemsOf(control));
                assertEquals("typed", textOf(control));
              });
          clickButton(dialog, "System.Button.Cancel");
        });
  }

  @Test
  void messagesAreComplete() {
    for (MqttVersion version : MqttVersion.values()) {
      assertFalse(version.getDescription().startsWith("!"), version.name());
    }
    assertFalse(publisherTitle().startsWith("!"));
    assertFalse(subscriberTitle().startsWith("!"));
    assertFalse(BaseMessages.getString(BaseMqttMeta.class, "BaseMqttMeta.Tab.Tls").startsWith("!"));
  }

  // ---------------------------------------------------------------------------------------------

  private void withDialog(BaseMqttMeta<?, ?> meta, Consumer<SWTBot> interactions) {
    PipelineMeta pipelineMeta = new InputPipeline();
    pipelineMeta.setMetadataProvider(new MemoryMetadataProvider());
    String pluginId =
        meta instanceof MQTTPublisherMeta ? "MQTTPublisherMeta" : "MQTTSubscriberMeta";
    pipelineMeta.addTransform(new TransformMeta(pluginId, "mqtt", meta));
    Function<Shell, BaseMqttDialog> factory =
        meta instanceof MQTTPublisherMeta publisher
            ? parent -> new MQTTPublisherDialog(parent, new Variables(), publisher, pipelineMeta)
            : parent ->
                new MQTTSubscriberDialog(
                    parent, new Variables(), (MQTTSubscriberMeta) meta, pipelineMeta);
    openTitle.set(meta instanceof MQTTPublisherMeta ? publisherTitle() : subscriberTitle());
    withDialog(
        parent -> {
          BaseMqttDialog dialog = factory.apply(parent);
          openDialog.set(dialog);
          dialog.open();
        },
        bot -> interactions.accept(bot.shell(openTitle.get()).activate().bot()));
  }

  /** Reports two input fields without needing an input transform. */
  private static final class InputPipeline extends PipelineMeta {
    @Override
    public IRowMeta getPrevTransformFields(IVariables variables, String transformName) {
      RowMeta rowMeta = new RowMeta();
      rowMeta.addValueMeta(new ValueMetaString("message"));
      rowMeta.addValueMeta(new ValueMetaString("topic"));
      return rowMeta;
    }
  }

  private static String publisherTitle() {
    return BaseMessages.getString(MQTTPublisherMeta.class, "MQTTPublisherDialog.Shell.Title");
  }

  private static String subscriberTitle() {
    return BaseMessages.getString(MQTTSubscriberMeta.class, "MQTTSubscriberDialog.Shell.Title");
  }

  private static void clickButton(SWTBot dialog, String key) {
    dialog.button(buttonLabel(key)).click();
  }

  private static Control widget(String widgetId) {
    Control control = openDialog.get().getWidgets().getWidgetsMap().get(widgetId);
    if (control == null) {
      throw new AssertionError("no widget " + widgetId);
    }
    return control;
  }

  /** A text box with variables only disables the text inside it. */
  private static boolean isEnabled(String widgetId) {
    Control control = widget(widgetId);
    if (control instanceof Composite composite && !(control instanceof ComboVar)) {
      for (Control child : composite.getChildren()) {
        if (child instanceof Text text) {
          return text.isEnabled();
        }
      }
    }
    return control.isEnabled();
  }

  private static Control sslWidget(String widgetId) {
    Control control = openDialog.get().getSslWidgets().getWidgetsMap().get(widgetId);
    if (control == null) {
      throw new AssertionError("no TLS widget " + widgetId);
    }
    return control;
  }

  private static void setValue(String widgetId, String value) {
    setText(widget(widgetId), widgetId, value);
  }

  private static void setSslValue(String widgetId, String value) {
    setText(sslWidget(widgetId), widgetId, value);
  }

  /** Sets the text the way typing does, so the modify listeners run. */
  private static void setText(Control control, String widgetId, String value) {
    if (control instanceof ComboVar comboVar) {
      comboVar.setText(value);
      comboVar.getCComboWidget().notifyListeners(SWT.Modify, new Event());
    } else if (control instanceof Combo combo) {
      combo.setText(value);
      combo.notifyListeners(SWT.Selection, new Event());
    } else if (control instanceof Text text) {
      text.setText(value);
    } else if (control instanceof Composite composite) {
      for (Control child : composite.getChildren()) {
        if (child instanceof Text text) {
          text.setText(value);
          return;
        }
      }
      throw new AssertionError(widgetId + " has no text box: " + control);
    } else {
      throw new AssertionError(widgetId + " is not a text box or combo: " + control);
    }
  }

  private static String[] itemsOf(Control control) {
    if (control instanceof ComboVar comboVar) {
      return comboVar.getItems();
    }
    return ((Combo) control).getItems();
  }

  private static String textOf(Control control) {
    if (control instanceof ComboVar comboVar) {
      return comboVar.getText();
    }
    return ((Combo) control).getText();
  }

  private static void setChecked(String widgetId, boolean checked) {
    Control control = widget(widgetId);
    assertTrue(control instanceof Button, widgetId + " is not a checkbox: " + control);
    Button button = (Button) control;
    button.setSelection(checked);
    button.notifyListeners(SWT.Selection, new Event());
  }
}
