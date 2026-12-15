/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hop.pipeline.transforms.fileinput.text;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.commons.vfs2.FileName;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.FileSystem;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.commons.vfs2.FileSystemOptions;
import org.apache.commons.vfs2.provider.AbstractFileName;
import org.apache.commons.vfs2.provider.FileProvider;
import org.apache.commons.vfs2.provider.local.DefaultLocalFileProvider;
import org.apache.commons.vfs2.provider.local.LocalFile;
import org.apache.commons.vfs2.provider.local.LocalFileName;
import org.apache.commons.vfs2.provider.local.LocalFileSystem;
import org.apache.hop.core.exception.HopPluginException;
import org.apache.hop.core.plugins.IClassLoadingPlugin;
import org.apache.hop.core.plugins.IPlugin;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.core.vfs.plugin.IVfs;
import org.apache.hop.core.vfs.plugin.VfsPluginType;

/**
 * Local files under the scheme {@value #SCHEME}, behaving like cloud storage did on a detach: the
 * file object forgets its size, and reports 0 until it is attached again. Counts how often the file
 * object of each file is closed, which detaches it.
 */
final class CloseCountingFileProvider extends DefaultLocalFileProvider {

  static final String SCHEME = "closecount";

  private static final Map<String, AtomicInteger> CLOSES = new ConcurrentHashMap<>();

  private static IPlugin plugin;

  /**
   * Registers the scheme as a VFS plugin, so that every file system manager has it: also the one of
   * a pipeline running against metadata of its own.
   */
  @SuppressWarnings({"unchecked", "rawtypes"})
  static synchronized void register() throws HopPluginException {
    if (plugin != null) {
      return;
    }
    IVfs vfs =
        new IVfs() {
          @Override
          public String[] getUrlSchemes() {
            return new String[] {SCHEME};
          }

          @Override
          public FileProvider getProvider() {
            return new CloseCountingFileProvider();
          }

          @Override
          public Map<String, FileProvider> getProviders(IVariables variables) {
            return Map.of();
          }
        };
    IPlugin vfsPlugin =
        mock(IPlugin.class, withSettings().extraInterfaces(IClassLoadingPlugin.class));
    when(vfsPlugin.getIds()).thenReturn(new String[] {"close-counting-test-vfs"});
    when(vfsPlugin.getName()).thenReturn("Close counting test VFS");
    when(vfsPlugin.getMainType()).thenReturn((Class) IVfs.class);
    when(((IClassLoadingPlugin) vfsPlugin).loadClass(IVfs.class)).thenReturn(vfs);
    PluginRegistry.getInstance().registerPlugin(VfsPluginType.class, vfsPlugin);
    plugin = vfsPlugin;
    // Managers built before the plugin don't know the scheme
    HopVfs.reset();
  }

  static synchronized void unregister() {
    if (plugin != null) {
      PluginRegistry.getInstance().removePlugin(VfsPluginType.class, plugin);
      plugin = null;
      HopVfs.reset();
    }
  }

  /** The VFS name of a local file under this scheme. */
  static String uri(Path file) {
    return SCHEME + "://" + file.toAbsolutePath();
  }

  /** How often the file object of a local file was closed. */
  static int closes(Path file) {
    AtomicInteger count = CLOSES.get(file.toAbsolutePath().toString());
    return count == null ? 0 : count.get();
  }

  @Override
  protected FileSystem doCreateFileSystem(FileName name, FileSystemOptions options) {
    LocalFileName rootName = (LocalFileName) name;
    return new LocalFileSystem(rootName, rootName.getRootFile(), options) {
      @Override
      protected FileObject createFile(AbstractFileName fileName) throws FileSystemException {
        return new DetachingFile(this, rootName.getRootFile(), fileName);
      }
    };
  }

  private static final class DetachingFile extends LocalFile {
    private volatile boolean attached;

    DetachingFile(LocalFileSystem fileSystem, String rootFile, AbstractFileName name) {
      super(fileSystem, rootFile, name);
    }

    @Override
    protected void doAttach() throws Exception {
      super.doAttach();
      attached = true;
    }

    @Override
    protected void doDetach() throws Exception {
      attached = false;
      super.doDetach();
    }

    @Override
    public void close() throws FileSystemException {
      CLOSES.computeIfAbsent(getName().getPath(), path -> new AtomicInteger()).incrementAndGet();
      super.close();
    }

    @Override
    protected long doGetContentSize() throws Exception {
      return attached ? super.doGetContentSize() : 0;
    }
  }
}
