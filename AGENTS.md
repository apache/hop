<!--
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Agent Guide for hop

This file is read by automated agents (security scanners, code analyzers,
AI assistants) and human contributors working on this repository. Keep it
concise — we will expand the sections below over time.

## Build & test

- **Requirements:** Java 21 (JDK) and Maven 3.6.3+ — or use the bundled wrapper
  `./mvnw` (no local Maven needed).
- **Build + unit tests:** `./mvnw clean install` (build with Java 21, otherwise
  tests are skipped). On Linux wrap a desktop run with
  `./tools/with-isolated-display.sh` so SWT UI tests do not steal the
  interactive session. `-Pskip-uitest` excludes them; `-Puitest` runs *only*
  those tests.

## Conventions

- **Formatting:** code is formatted with Spotless. Run `./mvnw spotless:apply`
  before committing; CI runs `spotless:check`.
- **Imports:** never use a star import, static or otherwise
  (`import org.example.*`, `import static org.junit.jupiter.api.Assertions.*`).
  Checkstyle `AvoidStarImport` fails the build. Import each type and each
  static method by name. Drop an import that nothing in the file calls.
- **Testcontainers:** a test class that starts a container carries
  `@DisabledIfSystemProperty(named = "SkipTestContainers", matches = "true")`
  at class level. The Jenkins build sets `-DSkipTestContainers=true`; GitHub
  Actions and local builds still run these tests.
- **UI tests:** a SWTBot UI test class carries `@Tag("uitest")` on the class and
  its name ends in `UiTest` (`AbortDialogUiTest`). Surefire selects UI tests by
  that name, and Checkstyle fails the build when a class has only one of the
  two. Do not name an ordinary unit test `*UiTest`, even when the class under
  test ends in `Ui` (`ConstUi` → `ConstUiValuesTest`). See
  `docs/hop-dev-manual/modules/ROOT/pages/testing/ui-testing.adoc`.
- **License headers:** every new source/text file needs the Apache License 2.0
  header — Apache RAT fails the build otherwise.
- **Contributing & PRs:** see [CONTRIBUTING.md](./CONTRIBUTING.md).

## Security

Security model: [SECURITY.md](./SECURITY.md)

Agents that scan this repository should consult `SECURITY.md` and the
threat model it links before reporting issues.

# Apache Commons VFS

Unless there really is no other choice, files are read from or written to using Apache Commons VFS, HopVfs.getInputStream() or HopVfs.getOutputStream().  Use of java.io.File is reserved for rare and exceptional cases. The default is to use org.apache.commons.vfs2.FileObject instead.

# Build Apache Hop with isolated display

When building the `ui` maven component make sure to do this with an isolated display to prevent instantiating focus-stealing UI artifacts on the developers display. Use tools/with-isolated-display.sh to do this, for example:

```
tools/with-isolated-display.sh mvn -T10 -pl ui clean install
```

or a full build of the Apache Hop assembly

```
tools/with-isolated-display.sh mvn -T10 clean install
```

# GUI-backed features

We want to avoid building any functionality that is only expressed in a file and not in a GUI element.

# Apache Hop GUI dialogs

When building or changing a transform, action, metadata, or run-configuration dialog in Apache Hop (core or a plugin), **do not hand-layout FormAttachment rows on the shell first**. Start with annotated metadata widgets and a grouped `GuiCompositeWidgets` container.

## Why groups

A flat `createCompositeWidgets` / `addScrolledComposite` form cannot simultaneously:

- keep the dialog resizable
- keep OK/Cancel pinned to the bottom of the shell
- keep those buttons strictly below the last widget

The fields and the button bar fight for the same vertical space, so the buttons overlap the lower widgets. Putting `@GuiWidgetElement` fields in a **group** makes `GuiCompositeWidgets` build a container that fills the area between the name/header line and the button bar, with a **scrolled composite inside** (tabs, boxes, or list). Resize works; buttons stay put; overflow scrolls.

## Default recipe

1. Annotate the Meta (or equivalent) class with `@GuiPlugin` and Lombok `@Getter` / `@Setter`.
2. Give the dialog a `GUI_PLUGIN_ELEMENT_PARENT_ID` constant.
3. Annotate every user-visible field with `@HopMetadataProperty` **and** `@GuiWidgetElement`.
4. Put every field in a group. Repeat `groupType` on each field (the first non-`NONE` value wins; mixed types fall back to tabs).
   One options panel: `groupType = GuiWidgetGroupType.BOXES` and a single `group` (see `DataSetOutputMeta`).
   Several sections: `GuiWidgetGroupType.TABS` with distinct `group` names and `groupOrder`.
5. In the dialog `open()`: `createShell(...)`, `buildButtonBar().ok(...).cancel(...).build()`, then `GuiCompositeWidgets.addScrolledComposite(shell, variables, wTransformName, wOk, PARENT_ID, input)`.
6. On OK, `widgets.getWidgetsContents(input, PARENT_ID)` and set the transform/action name. Do not copy fields by hand.

```java
@GuiWidgetElement(
    id = WIDGET_DATA_SET_NAME,
    order = "0100",
    type = GuiElementType.METADATA,
    metadata = DataSet.class,
    label = "i18n::DataSetOutputMeta.DataSetName.Label",
    toolTip = "i18n::DataSetOutputMeta.DataSetName.Tooltip",
    parentId = GUI_PLUGIN_ELEMENT_PARENT_ID,
    groupType = GuiWidgetGroupType.BOXES,
    group = "Data Set")
@HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.PIPELINE_DATA_SET)
private String dataSetName;
```

Use `GuiElementType` that matches the value: `METADATA`, `FOLDER`, `FILENAME`, `TEXT`, `CHECKBOX`, `COMBO`, and so on. Labels and tooltips live in the Meta's `messages_en_US.properties`; quote variable examples as `'${HOP_DATASETS_FOLDER}'`.

## When not to flatten the form

Hand-built SWT is for things annotations cannot express (canvas, custom painters). A `TableView` or similar extra composite belongs in the same grouped layout via `GuiCompositeWidgets.registerExtraGroup(...)`, not as a free-floating control under the button bar.

Listeners (`IGuiPluginCompositeWidgetsListener`) are for enable/disable and `setChanged()`, not for creating the fields.

# Enums in Hop GUI and Hop Web

An enum that appears in a Hop GUI or Hop Web control (a combo, a table column, a set of options) implements `org.apache.hop.metadata.api.IEnumHasCodeAndDescription`.

- `getCode()` is the stable value stored in metadata. For a new enum that is the constant name. Do not change a code that projects already store.
- `getDescription()` is the label a person sees. Load it with `BaseMessages` from the enum's `messages_en_US.properties`. `GuiCompositeWidgets` lists that description in a combo or table cell and writes the selection back by looking up the description, then the code, then the constant name.
- Do not override `toString()` to return the description. `toString()` stays the constant name.

# Hop i18n resource bundles

Values defined in resource bundles (resource files in `messages/messages\*.properties` files) need to be properly escaped and quoted.  This means that variables expressions like `${VARIABLE}` really need to be surrounded with single quotes like this: `'${VARIABLE}'`.

# Lombok

Apache Hop and related projects should use Lombok for all classes to avoid cluttering classes with boilerplate getter/setter methods.

# Metadata type keys

The `key` of `@HopMetadata` is the metadata plugin ID and the name of the folder its objects are stored in (`metadata/<key>/<name>.json`). It is also written into serialized metadata exports and matched against `disabledGuiElements`. Treat it as a public, persisted identifier.

- **New metadata types:** the key is lower-case and dash-separated (kebab-case) and names what the type is, for example `mail-server-connection` or `pipeline-run-configuration`. Never use PascalCase or the Java class name. Check this on every new or changed `@HopMetadata` annotation, including in reviews.
- **Renaming a key:** never change an existing key without moving the old one to `legacyKeys`, for example `key = "mail-server-connection", legacyKeys = {"MailServerConnection"}`. Objects in the old folder keep loading, and each one moves to the new folder the next time it is saved. Without `legacyKeys`, existing projects silently lose those objects.
- **Code that works with type keys or metadata files** must go through `HopMetadataUtil.getAllKeys()` / `matchesKey()` or `JsonMetadataSerializer.findFilename()`, not `annotation.key()` alone. Otherwise objects still in a legacy folder are missed.
- `rdbms` predates this convention and stays as it is.

# Markdown notes in pipelines and workflows

Whenever you add or update notepads in Apache Hop pipelines (`.hpl`) or workflows (`.hwf`) — including samples, templates, and documentation examples — write them in **Markdown format**:

- Set `<markdown>Y</markdown>` and choose an appropriate semantic `<notetype>` (`GENERAL`, `INFORMATION`, `IMPORTANT`, or `WARNING`). When `markdown` is `Y`, Hop GUI applies system styling for colors, borders, and icons automatically.
- **Always link specific files instead of referencing them by bare name.** Any time a note mentions another pipeline (`.hpl`), workflow (`.hwf`), or any other file that can be opened in Hop GUI (such as `.md`, `.yaml`, `.csv`, `.txt`, `.json`, `.xml`, `.sql`, `.svg`), make it a clickable Markdown link to that specific file using a path relative to the host pipeline or workflow with forward slashes (or a variable path like `${PROJECT_HOME}/...`), for example:
  - `[02-inject-and-load-staging-table.hpl](02-inject-and-load-staging-table.hpl)`
  - `[01-customers.yaml](metadata/01-customers.yaml)`
  - `[README.md](README.md)`
  - `[dwh-staging-sqlite.json](../../metadata/rdbms/dwh-staging-sqlite.json)`
  Do not link folders or wildcards (`metadata/*.yaml`), because Hop GUI's note link handler resolves individual files registered in `HopFileTypeRegistry`.
- **Link web references** with standard Markdown links (`[Metadata Injection documentation](https://hop.apache.org/manual/latest/pipeline/metadata-injection.html)`) whenever referencing Apache Hop manual pages or external resources.
- **Embed images when helpful** using `![alt text](relative/or/${PROJECT_HOME}/path.svg)` (SVG, PNG, or JPEG resolved via `HopVfs`; network `http(s)://` URLs are rejected for note images).
- Remember standard XML escaping inside `<note>...</note>` (`&amp;`, `&lt;`, `&gt;`).
