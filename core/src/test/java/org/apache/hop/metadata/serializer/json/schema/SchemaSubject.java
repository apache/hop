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

package org.apache.hop.metadata.serializer.json.schema;

import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.gui.plugin.GuiElementType;
import org.apache.hop.core.gui.plugin.GuiTableColumn;
import org.apache.hop.core.gui.plugin.GuiTableColumnType;
import org.apache.hop.core.gui.plugin.GuiWidgetElement;
import org.apache.hop.metadata.api.HopMetadata;
import org.apache.hop.metadata.api.HopMetadataBase;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadata;
import org.apache.hop.metadata.serializer.json.occupation.Occupation;
import org.apache.hop.metadata.serializer.json.person.Address;
import org.apache.hop.metadata.serializer.json.person.interest.IInterest;

/** A metadata type with a property of every kind the JSON serializer writes. */
@Getter
@Setter
@HopMetadata(
    key = "schema-subject",
    legacyKeys = {"SchemaSubject"},
    name = "Schema subject",
    description = "Has a property of every kind",
    category = "Testing",
    documentationUrl = "/metadata-types/schema-subject.html")
public class SchemaSubject extends HopMetadataBase implements IHopMetadata {

  public enum Unit {
    SECONDS,
    MINUTES
  }

  /** A row of a table in Hop GUI. */
  @Getter
  @Setter
  public static class Header {
    @GuiTableColumn(type = GuiTableColumnType.TEXT)
    @HopMetadataProperty
    private String name;

    /** Hidden in Hop GUI, but stored as it is. */
    @GuiTableColumn(type = GuiTableColumnType.TEXT, password = true)
    @HopMetadataProperty
    private String value;
  }

  @HopMetadataProperty(key = "server_host", description = "The host to connect to")
  private String hostname;

  @HopMetadataProperty(password = true, description = "The password of the account")
  private String password;

  /** Hidden in Hop GUI, but stored as it is. */
  @GuiWidgetElement(type = GuiElementType.TEXT, password = true)
  @HopMetadataProperty
  private String apiKey;

  @HopMetadataProperty private List<Header> headers;

  @HopMetadataProperty private int port;

  @HopMetadataProperty private Long timeout;

  @HopMetadataProperty private boolean active;

  @HopMetadataProperty private Boolean verbose;

  @HopMetadataProperty private Unit unit;

  @HopMetadataProperty private Date created;

  @HopMetadataProperty private Map<String, String> options;

  @HopMetadataProperty private List<String> tags;

  @HopMetadataProperty private Address address;

  @HopMetadataProperty(storeListAsJsonString = true)
  private List<Address> addresses;

  @HopMetadataProperty(storeWithName = true)
  private Occupation occupation;

  @HopMetadataProperty(storeWithName = true)
  private List<Occupation> pastOccupations;

  @HopMetadataProperty private IInterest interest;

  @HopMetadataProperty(hopMetadataPropertyType = HopMetadataPropertyType.RDBMS_CONNECTION)
  private String connection;

  public SchemaSubject() {
    options = new HashMap<>();
    tags = new ArrayList<>();
    addresses = new ArrayList<>();
    pastOccupations = new ArrayList<>();
  }

  /** The serializer reads a Boolean through an is-getter, which Lombok doesn't generate for it. */
  public Boolean isVerbose() {
    return verbose;
  }
}
