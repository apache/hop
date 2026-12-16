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

package org.apache.hop.spark.pipeline.handler;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLClientInfoException;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.spark.TaskContext;

/** Observes calls before delegating to H2; a top-level class for Spark's driver registry. */
public class ClientInfoTestDriver extends org.h2.Driver {
  static final String UNSUPPORTED_KEY = "Unsupported";
  static final List<ConnectionCall> CONNECTIONS = new CopyOnWriteArrayList<>();

  record ConnectionCall(
      int partition, Properties loginProperties, Map<String, String> clientInfo) {}

  @Override
  public Connection connect(String url, Properties info) throws SQLException {
    Connection connection = super.connect(url, info);
    if (connection == null) {
      return null;
    }
    TaskContext task = TaskContext.get();
    Properties copy = new Properties();
    copy.putAll(info);
    Map<String, String> clientInfo = new ConcurrentHashMap<>();
    CONNECTIONS.add(new ConnectionCall(task == null ? -1 : task.partitionId(), copy, clientInfo));
    return (Connection)
        Proxy.newProxyInstance(
            ClientInfoTestDriver.class.getClassLoader(),
            new Class<?>[] {Connection.class},
            (proxy, method, args) -> {
              if ("setClientInfo".equals(method.getName()) && args.length == 2) {
                String key = (String) args[0];
                clientInfo.put(key, (String) args[1]);
                if (UNSUPPORTED_KEY.equals(key)) {
                  throw new SQLClientInfoException("Not supported by the test driver", Map.of());
                }
                return null;
              }
              try {
                return method.invoke(connection, args);
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
            });
  }
}
