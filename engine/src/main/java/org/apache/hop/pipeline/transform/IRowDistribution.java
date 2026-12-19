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

package org.apache.hop.pipeline.transform;

import java.util.List;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.plugins.PluginRegistry;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.svg.SvgFile;
import org.apache.hop.metadata.api.HopMetadataObject;
import org.apache.hop.metadata.api.IHopMetadataObjectFactory;

@HopMetadataObject(
    xmlKey = "custom_distribution",
    objectFactory = IRowDistribution.RowDistributionFactory.class,
    optionalValue = true)
public interface IRowDistribution {

  /**
   * @return The row distribution code (plugin id)
   */
  String getCode();

  /**
   * @return The row distribution description (plugin description)
   */
  String getDescription();

  /**
   * Do the actual row distribution in the transform
   *
   * @param rowMeta the meta-data of the row to distribute
   * @param row the data of the row data to distribute
   * @param iTransform The transform to distribute the rows in
   * @throws HopTransformException In case there's an error
   */
  void distributeRow(IRowMeta rowMeta, Object[] row, ITransform iTransform)
      throws HopTransformException;

  /**
   * Which mini-icon needs to be shown on the hop?
   *
   * @return the available svg file or null if the standard icon needs to be used.
   */
  SvgFile getDistributionImage();

  final class RowDistributionFactory implements IHopMetadataObjectFactory {
    @Override
    public Object createObject(String id, Object parentObject) throws HopException {
      return PluginRegistry.getInstance()
          .loadClass(RowDistributionPluginType.class, id, IRowDistribution.class);
    }

    @Override
    public List<String> getObjectIds() {
      return IHopMetadataObjectFactory.pluginIds(RowDistributionPluginType.class);
    }

    @Override
    public String getObjectId(Object object) throws HopException {
      return PluginRegistry.getInstance().getPluginId(RowDistributionPluginType.class, object);
    }
  }
}
