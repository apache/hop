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

package org.apache.hop.core.vectorstore;

import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IEnumHasCodeAndDescription;

/**
 * How a collection compares vectors. Every vector store type turns its own distance or similarity
 * into the same score, where higher is nearer, so a minimum score means the same on every store:
 *
 * <ul>
 *   <li>{@link #COSINE}: the cosine similarity, from -1 to 1
 *   <li>{@link #L2}: 1 / (1 + the Euclidean distance), from 0 to 1
 *   <li>{@link #INNER_PRODUCT}: the inner (dot) product
 * </ul>
 */
public enum VectorDistanceMetric implements IEnumHasCodeAndDescription {
  COSINE,
  L2,
  INNER_PRODUCT;

  private static final Class<?> PKG = VectorDistanceMetric.class;

  @Override
  public String getCode() {
    return name();
  }

  @Override
  public String getDescription() {
    return BaseMessages.getString(PKG, "VectorDistanceMetric." + name());
  }

  /** The metric with this code, COSINE when it is empty or unknown. */
  public static VectorDistanceMetric lookupCode(String code) {
    for (VectorDistanceMetric metric : values()) {
      if (metric.name().equalsIgnoreCase(code)) {
        return metric;
      }
    }
    return COSINE;
  }

  /** The score of a cosine distance: 1 - distance. */
  public static double scoreOfCosineDistance(double distance) {
    return 1.0 - distance;
  }

  /** The score of a Euclidean distance: 1 / (1 + distance). */
  public static double scoreOfEuclideanDistance(double distance) {
    return 1.0 / (1.0 + distance);
  }

  /** The score of a squared Euclidean distance: 1 / (1 + its square root). */
  public static double scoreOfSquaredEuclideanDistance(double squaredDistance) {
    return scoreOfEuclideanDistance(Math.sqrt(Math.max(0.0, squaredDistance)));
  }

  /** The score of a negated inner product, a distance where lower is nearer. */
  public static double scoreOfNegativeInnerProduct(double negativeInnerProduct) {
    return -negativeInnerProduct;
  }
}
