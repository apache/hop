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

package org.apache.hop.metadata.rest;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Const;
import org.apache.hop.core.Props;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.rest.client.RestClientSettings;
import org.apache.hop.metadata.rest.client.RestOAuth2Grant;
import org.apache.hop.metadata.rest.client.RestOAuth2Pkce;
import org.apache.hop.metadata.rest.client.RestOAuth2TokenProvider;
import org.apache.hop.ui.core.PropsUi;
import org.apache.hop.ui.core.dialog.BaseDialog;
import org.apache.hop.ui.core.dialog.ErrorDialog;
import org.apache.hop.ui.core.dialog.MessageBox;
import org.apache.hop.ui.core.gui.GuiResource;
import org.apache.hop.ui.core.metadata.MetadataEditor;
import org.apache.hop.ui.core.metadata.MetadataManager;
import org.apache.hop.ui.core.widget.ColumnInfo;
import org.apache.hop.ui.core.widget.ComboVar;
import org.apache.hop.ui.core.widget.NamingSchemeTypes;
import org.apache.hop.ui.core.widget.PasswordTextVar;
import org.apache.hop.ui.core.widget.TableView;
import org.apache.hop.ui.core.widget.TextVar;
import org.apache.hop.ui.hopgui.HopGui;
import org.apache.hop.ui.pipeline.transform.BaseTransformDialog;
import org.eclipse.swt.SWT;
import org.eclipse.swt.custom.CTabFolder;
import org.eclipse.swt.custom.CTabItem;
import org.eclipse.swt.custom.ScrolledComposite;
import org.eclipse.swt.events.SelectionAdapter;
import org.eclipse.swt.events.SelectionEvent;
import org.eclipse.swt.graphics.Rectangle;
import org.eclipse.swt.layout.FormAttachment;
import org.eclipse.swt.layout.FormData;
import org.eclipse.swt.layout.FormLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Group;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.TableItem;
import org.eclipse.swt.widgets.Text;

/**
 * UI editor for {@link RestConnection} metadata.
 *
 * <p>This editor builds dynamic authentication sections (No Auth, API Key, Basic, Bearer and
 * Certificate), and maps widget state to/from the metadata model.
 */
public class RestConnectionEditor extends MetadataEditor<RestConnection> {
  private static final Class<?> PKG = RestConnectionEditor.class;

  /**
   * No longer offered as an authentication type: mTLS is a property of the TLS handshake, not of
   * the Authorization header, and it is configured by the client certificate fields in the SSL
   * section. Listing it here made it look mutually exclusive with Basic/Bearer/API key, when in
   * fact a client certificate combines with any of them — and selecting it configured nothing at
   * all, because RestConnection only ever reads the keystore settings. Kept as a constant so a
   * connection stored with this value can still be recognised and migrated on load.
   */
  public static final String CERTIFICATE = "Certificate";

  public static final String API_KEY = "API Key";
  public static final String NO_AUTH = "No Auth";
  public static final String BASIC = "Basic";
  public static final String BEARER = "Bearer";
  public static final String OAUTH2 = "OAuth 2";

  private TextVar wName;

  private TextVar wBaseUrl;
  private TextVar wTestUrl;
  private ComboVar wAuthType;
  private static final String[] AUTH_TYPES = {NO_AUTH, API_KEY, BASIC, BEARER, OAUTH2};

  private Composite wAuthComp;

  // Bearer token
  private PasswordTextVar wBearerValue;

  // Basic auth token
  private TextVar wUsername;
  private PasswordTextVar wPassword;

  // API Key
  private TextVar wAuthorizationName;
  private TextVar wAuthorizationPrefix;
  private PasswordTextVar wAuthorizationValue;

  // SSL / TrustStore
  private TextVar wTrustStorePassword;
  private TextVar wTrustStoreFile;
  private Button wbTrustStoreFile;
  private Button wIgnoreSsl;

  // Client Certificate / KeyStore
  private TextVar wKeyStoreFile;
  private PasswordTextVar wKeyStorePassword;
  private ComboVar wKeyStoreType;
  private PasswordTextVar wKeyPassword;
  private TextVar wCertificateAlias;

  private Button wPreemptiveBasicAuth;
  private TextVar wOauth2TokenUrl;
  private ComboVar wOauth2Grant;
  private TextVar wOauth2ClientId;
  private PasswordTextVar wOauth2ClientSecret;
  private PasswordTextVar wOauth2RefreshToken;
  private TextVar wOauth2Scope;
  private Button wOauth2CredentialsInBody;
  private TextVar wOauth2AuthorizationUrl;
  private TextVar wOauth2RedirectUri;
  private Button wOauth2Authorize;

  private TextVar wConnectTimeout;
  private TextVar wReadTimeout;
  private ComboVar wProxyScheme;
  private TextVar wProxyHost;
  private TextVar wProxyPort;
  private TextVar wProxyUsername;
  private TextVar wProxyPassword;
  private TextVar wNonProxyHosts;

  private TableView wHeaders;

  private ComboVar wPaginationType;
  private TextVar wPageParamName;
  private TextVar wOffsetParamName;
  private TextVar wLimitParamName;
  private TextVar wDefaultLimit;
  private TextVar wCursorJsonPath;
  private TextVar wCursorXPath;
  private TextVar wNextPageUrlJsonPath;
  private TextVar wNextPageUrlXPath;
  private TextVar wFirstPageNumber;
  private TextVar wPageSizeParamName;
  private TextVar wItemsJsonPath;
  private TextVar wItemsXPath;
  private TextVar wTotalCountJsonPath;
  private TextVar wTotalCountXPath;

  private final int middle;
  private final int margin;
  private IVariables variables;
  Control lastControl;

  private Group gAuth;
  private ScrolledComposite wsAuthComp;

  /**
   * Guard flag used while metadata is copied into widgets.
   *
   * <p>When true, widget listeners must not call {@link #setChanged()} because modifications are
   * triggered by UI refresh/rebuild, not by user edits.
   */
  private boolean loadingContent;

  public RestConnectionEditor(
      HopGui hopGui, MetadataManager<RestConnection> manager, RestConnection restConnection) {
    super(hopGui, manager, restConnection);

    middle = PropsUi.getInstance().getMiddlePct();
    margin = PropsUi.getMargin();
  }

  /** Builds the editor UI, wires listeners, then loads metadata values into widgets. */
  @Override
  public void createControl(Composite composite) {

    variables = hopGui.getVariables();

    // The name
    Label wlName = new Label(composite, SWT.RIGHT);
    PropsUi.setLook(wlName);
    wlName.setText(BaseMessages.getString(PKG, "RestConnectionEditor.Name"));
    FormData fdlName = new FormData();
    fdlName.top = new FormAttachment(0, margin);
    fdlName.left = new FormAttachment(0, 0); // First one in the left top corner
    fdlName.right = new FormAttachment(middle, -margin);
    wlName.setLayoutData(fdlName);
    wName =
        new TextVar(hopGui.getVariables(), composite, SWT.SINGLE | SWT.LEFT | SWT.BORDER)
            .asNameField(NamingSchemeTypes.HOP_METADATA);
    PropsUi.setLook(wName);
    FormData fdName = new FormData();
    fdName.top = new FormAttachment(wlName, 0, SWT.CENTER);
    fdName.left = new FormAttachment(middle, 0); // To the right of the label
    fdName.right = new FormAttachment(95, 0);
    wName.setLayoutData(fdName);
    lastControl = wName;

    CTabFolder wTabFolder = new CTabFolder(composite, SWT.BORDER);
    PropsUi.setLook(wTabFolder, Props.WIDGET_STYLE_TAB);

    FormData fdTabFolder = new FormData();
    fdTabFolder.left = new FormAttachment(0, 0);
    fdTabFolder.top = new FormAttachment(wName, margin);
    fdTabFolder.right = new FormAttachment(100, 0);
    fdTabFolder.bottom = new FormAttachment(100, -margin);
    wTabFolder.setLayoutData(fdTabFolder);

    CTabItem wConnectionTabItem = new CTabItem(wTabFolder, SWT.NONE);
    wConnectionTabItem.setFont(GuiResource.getInstance().getFontDefault());
    wConnectionTabItem.setText(
        BaseMessages.getString(PKG, "RestConnectionEditor.Tab.Connection.Title"));

    Composite wConnInner = new Composite(wTabFolder, SWT.NONE);
    FormLayout connInnerLayout = new FormLayout();
    connInnerLayout.marginWidth = PropsUi.getFormMargin();
    connInnerLayout.marginHeight = PropsUi.getFormMargin();
    wConnInner.setLayout(connInnerLayout);
    PropsUi.setLook(wConnInner);
    wConnectionTabItem.setControl(wConnInner);

    // start authentication group (first section on Connection tab)
    gAuth = new Group(wConnInner, SWT.SHADOW_ETCHED_IN);
    gAuth.setText(BaseMessages.getString(PKG, "RestConnectionEditor.AuthGroup.Label"));
    FormLayout gAuthLayout = new FormLayout();
    gAuthLayout.marginWidth = 3;
    gAuthLayout.marginHeight = 3;
    gAuth.setLayout(gAuthLayout);
    PropsUi.setLook(gAuth);

    Label wlAuthType = new Label(gAuth, SWT.RIGHT);
    PropsUi.setLook(wlAuthType);
    wlAuthType.setText(BaseMessages.getString(PKG, "RestConnectionEditor.AuthType"));
    FormData fdlAuthType = new FormData();
    fdlAuthType.top = new FormAttachment(0, margin);
    fdlAuthType.left = new FormAttachment(0, 0);
    fdlAuthType.right = new FormAttachment(middle, -margin);
    wlAuthType.setLayoutData(fdlAuthType);
    wAuthType = new ComboVar(variables, gAuth, SWT.READ_ONLY | SWT.BORDER);
    PropsUi.setLook(wAuthType);
    FormData fdAuthType = new FormData();
    fdAuthType.top = new FormAttachment(wlAuthType, 0, SWT.CENTER);
    fdAuthType.left = new FormAttachment(middle, 0);
    fdAuthType.right = new FormAttachment(95, 0);
    wAuthType.setLayoutData(fdAuthType);

    wAuthType.setItems(AUTH_TYPES);
    wAuthType.addListener(
        SWT.Selection,
        e -> {
          markChangedIfUserEdit();
          if (wAuthType.getText().equals(NO_AUTH)) {
            addNoAuthFields();
          } else if (wAuthType.getText().equals(API_KEY)) {
            addApiKeyFields();
          } else if (wAuthType.getText().equals(BASIC)) {
            addBasicAuthFields();
          } else if (wAuthType.getText().equals(BEARER)) {
            addBearerFields();
          } else if (wAuthType.getText().equals(OAUTH2)) {
            addOAuth2Fields();
          }
        });

    wsAuthComp = new ScrolledComposite(gAuth, SWT.V_SCROLL | SWT.H_SCROLL);
    PropsUi.setLook(wsAuthComp);
    FormData fdAuthSComp = new FormData();
    fdAuthSComp.top = new FormAttachment(wAuthType, margin);
    fdAuthSComp.left = new FormAttachment(0, 0);
    fdAuthSComp.right = new FormAttachment(100, 0);
    fdAuthSComp.bottom = new FormAttachment(95, 0);
    wsAuthComp.setLayoutData(fdAuthSComp);

    wAuthComp = new Composite(wsAuthComp, SWT.BACKGROUND);
    PropsUi.setLook(wAuthComp);
    wAuthComp.setLayout(new FormLayout());
    FormData fdAuthComp = new FormData();
    fdAuthComp.left = new FormAttachment(0, 0);
    fdAuthComp.right = new FormAttachment(0, 0);
    fdAuthComp.top = new FormAttachment(95, 0);
    fdAuthComp.bottom = new FormAttachment(95, 0);
    wAuthComp.setLayoutData(fdAuthComp);
    wAuthComp.pack();

    wsAuthComp.setContent(wAuthComp);

    wAuthType.select(0);

    wAuthComp.layout();

    FormData fdAuth = new FormData();
    fdAuth.left = new FormAttachment(0, 0);
    fdAuth.top = new FormAttachment(0, margin);
    fdAuth.right = new FormAttachment(100, 0);
    gAuth.setLayoutData(fdAuth);

    // start of URL group
    Group gUrl = new Group(wConnInner, SWT.SHADOW_ETCHED_IN);
    gUrl.setText(BaseMessages.getString(PKG, "RestConnectionEditor.UrlGroup.Label"));
    FormLayout gUrlLayout = new FormLayout();
    gUrlLayout.marginWidth = 3;
    gUrlLayout.marginHeight = 3;
    gUrl.setLayout(gUrlLayout);
    PropsUi.setLook(gUrl);

    Label wlBaseUrl = new Label(gUrl, SWT.RIGHT);
    PropsUi.setLook(wlBaseUrl);
    wlBaseUrl.setText(BaseMessages.getString(PKG, "RestConnectionEditor.BaseUrl"));
    FormData fdlBaseUrl = new FormData();
    fdlBaseUrl.top = new FormAttachment(0, margin);
    fdlBaseUrl.left = new FormAttachment(0, 0);
    fdlBaseUrl.right = new FormAttachment(middle, -margin);
    wlBaseUrl.setLayoutData(fdlBaseUrl);
    wBaseUrl = new TextVar(variables, gUrl, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wBaseUrl);
    FormData fdBaseUrl = new FormData();
    fdBaseUrl.top = new FormAttachment(0, 0);
    fdBaseUrl.left = new FormAttachment(middle, 0);
    fdBaseUrl.right = new FormAttachment(100, 0);
    wBaseUrl.setLayoutData(fdBaseUrl);
    lastControl = wBaseUrl;

    Label wlTestUrl = new Label(gUrl, SWT.RIGHT);
    PropsUi.setLook(wlTestUrl);
    wlTestUrl.setText(BaseMessages.getString(PKG, "RestConnectionEditor.TestUrl"));
    FormData fdlTestUrl = new FormData();
    fdlTestUrl.top = new FormAttachment(lastControl, margin);
    fdlTestUrl.left = new FormAttachment(0, 0);
    fdlTestUrl.right = new FormAttachment(middle, -margin);
    wlTestUrl.setLayoutData(fdlTestUrl);
    wTestUrl = new TextVar(variables, gUrl, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wTestUrl);
    FormData fdTestUrl = new FormData();
    fdTestUrl.top = new FormAttachment(wlTestUrl, 0, SWT.CENTER);
    fdTestUrl.left = new FormAttachment(middle, 0);
    fdTestUrl.right = new FormAttachment(100, 0);
    wTestUrl.setLayoutData(fdTestUrl);
    lastControl = wTestUrl;

    FormData fdUrl = new FormData();
    fdUrl.top = new FormAttachment(gAuth, margin);
    fdUrl.left = new FormAttachment(0, 0);
    fdUrl.right = new FormAttachment(100, 0);
    gUrl.setLayoutData(fdUrl);
    // end URL group

    // start SSL group
    Group gSSLTrustStore = new Group(wConnInner, SWT.SHADOW_ETCHED_IN);
    gSSLTrustStore.setText(BaseMessages.getString(PKG, "RestConnectionEditor.SSLGroup.Label"));
    FormLayout gSSLTrustStoreLayout = new FormLayout();
    gSSLTrustStoreLayout.marginWidth = 3;
    gSSLTrustStoreLayout.marginHeight = 3;
    gSSLTrustStore.setLayout(gSSLTrustStoreLayout);
    PropsUi.setLook(gSSLTrustStore);

    Label wlTrustStoreFile = new Label(gSSLTrustStore, SWT.RIGHT);
    wlTrustStoreFile.setText(
        BaseMessages.getString(PKG, "RestConnectionEditor.TrustStoreFile.Label"));
    PropsUi.setLook(wlTrustStoreFile);
    FormData fdlTrustStoreFile = new FormData();
    fdlTrustStoreFile.left = new FormAttachment(0, 0);
    fdlTrustStoreFile.top = new FormAttachment(0, margin);
    fdlTrustStoreFile.right = new FormAttachment(middle, -margin);
    wlTrustStoreFile.setLayoutData(fdlTrustStoreFile);

    wbTrustStoreFile = new Button(gSSLTrustStore, SWT.PUSH | SWT.CENTER);
    PropsUi.setLook(wbTrustStoreFile);
    wbTrustStoreFile.setText(BaseMessages.getString(PKG, "System.Button.Browse"));
    FormData fdbTrustStoreFile = new FormData();
    fdbTrustStoreFile.right = new FormAttachment(100, 0);
    fdbTrustStoreFile.top = new FormAttachment(0, margin);
    wbTrustStoreFile.setLayoutData(fdbTrustStoreFile);

    wbTrustStoreFile.addListener(
        SWT.Selection,
        e ->
            BaseDialog.presentFileDialog(
                hopGui.getShell(),
                wTrustStoreFile,
                variables,
                new String[] {"*.)"},
                new String[] {BaseMessages.getString(PKG, "System.FileType.AllFiles")},
                true));

    wTrustStoreFile = new TextVar(variables, gSSLTrustStore, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wTrustStoreFile);
    FormData fdTrustStoreFile = new FormData();
    fdTrustStoreFile.left = new FormAttachment(middle, 0);
    fdTrustStoreFile.top = new FormAttachment(0, margin);
    fdTrustStoreFile.right = new FormAttachment(wbTrustStoreFile, -margin);
    wTrustStoreFile.setLayoutData(fdTrustStoreFile);

    Label wlTrustStorePassword = new Label(gSSLTrustStore, SWT.RIGHT);
    wlTrustStorePassword.setText(
        BaseMessages.getString(PKG, "RestConnectionEditor.TrustStorePassword.Label"));
    PropsUi.setLook(wlTrustStorePassword);
    FormData fdlTrustStorePassword = new FormData();
    fdlTrustStorePassword.left = new FormAttachment(0, 0);
    fdlTrustStorePassword.top = new FormAttachment(wbTrustStoreFile, margin);
    fdlTrustStorePassword.right = new FormAttachment(middle, -margin);
    wlTrustStorePassword.setLayoutData(fdlTrustStorePassword);
    wTrustStorePassword =
        new PasswordTextVar(variables, gSSLTrustStore, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wTrustStorePassword);
    FormData fdTrustStorePassword = new FormData();
    fdTrustStorePassword.left = new FormAttachment(middle, 0);
    fdTrustStorePassword.top = new FormAttachment(wbTrustStoreFile, margin);
    fdTrustStorePassword.right = new FormAttachment(100, 0);
    wTrustStorePassword.setLayoutData(fdTrustStorePassword);

    Label wlIgnoreSsl = new Label(gSSLTrustStore, SWT.RIGHT);
    wlIgnoreSsl.setText(BaseMessages.getString(PKG, "RestConnectionEditor.IgnoreSsl.Label"));
    PropsUi.setLook(wlIgnoreSsl);
    FormData fdLabel = new FormData();
    fdLabel.left = new FormAttachment(0, 0);
    fdLabel.top = new FormAttachment(wTrustStorePassword, margin);
    fdLabel.right = new FormAttachment(middle, -margin);
    wlIgnoreSsl.setLayoutData(fdLabel);
    wIgnoreSsl = new Button(gSSLTrustStore, SWT.CHECK);
    PropsUi.setLook(wIgnoreSsl);
    FormData fdButton = new FormData();
    fdButton.left = new FormAttachment(middle, 0);
    fdButton.top = new FormAttachment(wlIgnoreSsl, 0, SWT.CENTER);
    fdButton.right = new FormAttachment(100, 0);
    wIgnoreSsl.setLayoutData(fdButton);
    wIgnoreSsl.addSelectionListener(
        new SelectionAdapter() {
          @Override
          public void widgetSelected(SelectionEvent e) {
            markChangedIfUserEdit();
            activateTrustStoreFields();
          }
        });

    // Client Certificate section separator
    Label wlClientCert = new Label(gSSLTrustStore, SWT.SEPARATOR | SWT.HORIZONTAL);
    PropsUi.setLook(wlClientCert);
    FormData fdlClientCert = new FormData();
    fdlClientCert.left = new FormAttachment(0, 0);
    fdlClientCert.right = new FormAttachment(100, 0);
    fdlClientCert.top = new FormAttachment(wIgnoreSsl, margin * 2);
    wlClientCert.setLayoutData(fdlClientCert);

    Label wlClientCertLabel = new Label(gSSLTrustStore, SWT.LEFT);
    wlClientCertLabel.setText(
        BaseMessages.getString(PKG, "RestConnectionEditor.ClientCertificate.Label"));
    PropsUi.setLook(wlClientCertLabel);
    FormData fdlClientCertLabel = new FormData();
    fdlClientCertLabel.left = new FormAttachment(0, 0);
    fdlClientCertLabel.top = new FormAttachment(wlClientCert, margin);
    wlClientCertLabel.setLayoutData(fdlClientCertLabel);

    Label wlClientCertInfo = new Label(gSSLTrustStore, SWT.LEFT | SWT.WRAP);
    wlClientCertInfo.setText(
        BaseMessages.getString(PKG, "RestConnectionEditor.ClientCertificate.Info"));
    PropsUi.setLook(wlClientCertInfo);
    FormData fdlClientCertInfo = new FormData();
    fdlClientCertInfo.left = new FormAttachment(0, 0);
    fdlClientCertInfo.right = new FormAttachment(100, -margin);
    fdlClientCertInfo.top = new FormAttachment(wlClientCertLabel, margin);
    wlClientCertInfo.setLayoutData(fdlClientCertInfo);

    // KeyStore file
    Label wlKeyStoreFile = new Label(gSSLTrustStore, SWT.RIGHT);
    wlKeyStoreFile.setText(BaseMessages.getString(PKG, "RestConnectionEditor.KeyStoreFile.Label"));
    PropsUi.setLook(wlKeyStoreFile);
    FormData fdlKeyStoreFile = new FormData();
    fdlKeyStoreFile.left = new FormAttachment(0, 0);
    fdlKeyStoreFile.top = new FormAttachment(wlClientCertInfo, margin);
    fdlKeyStoreFile.right = new FormAttachment(middle, -margin);
    wlKeyStoreFile.setLayoutData(fdlKeyStoreFile);

    Button wbKeyStoreFile = new Button(gSSLTrustStore, SWT.PUSH | SWT.CENTER);
    PropsUi.setLook(wbKeyStoreFile);
    wbKeyStoreFile.setText(BaseMessages.getString(PKG, "System.Button.Browse"));
    FormData fdbKeyStoreFile = new FormData();
    fdbKeyStoreFile.right = new FormAttachment(100, 0);
    fdbKeyStoreFile.top = new FormAttachment(wlClientCertInfo, margin);
    wbKeyStoreFile.setLayoutData(fdbKeyStoreFile);

    wbKeyStoreFile.addListener(
        SWT.Selection,
        e ->
            BaseDialog.presentFileDialog(
                hopGui.getShell(),
                wKeyStoreFile,
                variables,
                new String[] {"*.p12;*.pfx;*.jks", "*.*"},
                new String[] {
                  BaseMessages.getString(PKG, "RestConnectionEditor.CertificateFiles"),
                  BaseMessages.getString(PKG, "System.FileType.AllFiles")
                },
                true));

    wKeyStoreFile = new TextVar(variables, gSSLTrustStore, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wKeyStoreFile);
    FormData fdKeyStoreFile = new FormData();
    fdKeyStoreFile.left = new FormAttachment(middle, 0);
    // The same anchor as this row's label and Browse button. Left on the section heading it sat on
    // the explanatory line above, with the text of that line running behind it.
    fdKeyStoreFile.top = new FormAttachment(wlClientCertInfo, margin);
    fdKeyStoreFile.right = new FormAttachment(wbKeyStoreFile, -margin);
    wKeyStoreFile.setLayoutData(fdKeyStoreFile);

    // KeyStore password
    Label wlKeyStorePassword = new Label(gSSLTrustStore, SWT.RIGHT);
    wlKeyStorePassword.setText(
        BaseMessages.getString(PKG, "RestConnectionEditor.KeyStorePassword.Label"));
    PropsUi.setLook(wlKeyStorePassword);
    FormData fdlKeyStorePassword = new FormData();
    fdlKeyStorePassword.left = new FormAttachment(0, 0);
    fdlKeyStorePassword.top = new FormAttachment(wbKeyStoreFile, margin);
    fdlKeyStorePassword.right = new FormAttachment(middle, -margin);
    wlKeyStorePassword.setLayoutData(fdlKeyStorePassword);

    wKeyStorePassword =
        new PasswordTextVar(variables, gSSLTrustStore, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wKeyStorePassword);
    FormData fdKeyStorePassword = new FormData();
    fdKeyStorePassword.left = new FormAttachment(middle, 0);
    fdKeyStorePassword.top = new FormAttachment(wbKeyStoreFile, margin);
    fdKeyStorePassword.right = new FormAttachment(100, 0);
    wKeyStorePassword.setLayoutData(fdKeyStorePassword);

    // KeyStore type
    Label wlKeyStoreType = new Label(gSSLTrustStore, SWT.RIGHT);
    wlKeyStoreType.setText(BaseMessages.getString(PKG, "RestConnectionEditor.KeyStoreType.Label"));
    PropsUi.setLook(wlKeyStoreType);
    FormData fdlKeyStoreType = new FormData();
    fdlKeyStoreType.left = new FormAttachment(0, 0);
    fdlKeyStoreType.top = new FormAttachment(wKeyStorePassword, margin);
    fdlKeyStoreType.right = new FormAttachment(middle, -margin);
    wlKeyStoreType.setLayoutData(fdlKeyStoreType);

    wKeyStoreType = new ComboVar(variables, gSSLTrustStore, SWT.READ_ONLY | SWT.BORDER);
    PropsUi.setLook(wKeyStoreType);
    wKeyStoreType.setItems(new String[] {"PKCS12", "JKS"});
    FormData fdKeyStoreType = new FormData();
    fdKeyStoreType.left = new FormAttachment(middle, 0);
    fdKeyStoreType.top = new FormAttachment(wlKeyStoreType, 0, SWT.CENTER);
    fdKeyStoreType.right = new FormAttachment(100, 0);
    wKeyStoreType.setLayoutData(fdKeyStoreType);

    // Key password (optional)
    Label wlKeyPassword = new Label(gSSLTrustStore, SWT.RIGHT);
    wlKeyPassword.setText(BaseMessages.getString(PKG, "RestConnectionEditor.KeyPassword.Label"));
    PropsUi.setLook(wlKeyPassword);
    FormData fdlKeyPassword = new FormData();
    fdlKeyPassword.left = new FormAttachment(0, 0);
    fdlKeyPassword.top = new FormAttachment(wKeyStoreType, margin);
    fdlKeyPassword.right = new FormAttachment(middle, -margin);
    wlKeyPassword.setLayoutData(fdlKeyPassword);

    wKeyPassword =
        new PasswordTextVar(variables, gSSLTrustStore, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wKeyPassword);
    wKeyPassword.setToolTipText(
        BaseMessages.getString(PKG, "RestConnectionEditor.KeyPassword.Tooltip"));
    FormData fdKeyPassword = new FormData();
    fdKeyPassword.left = new FormAttachment(middle, 0);
    fdKeyPassword.top = new FormAttachment(wKeyStoreType, margin);
    fdKeyPassword.right = new FormAttachment(100, 0);
    wKeyPassword.setLayoutData(fdKeyPassword);

    // Certificate alias (optional)
    Label wlCertificateAlias = new Label(gSSLTrustStore, SWT.RIGHT);
    wlCertificateAlias.setText(
        BaseMessages.getString(PKG, "RestConnectionEditor.CertificateAlias.Label"));
    PropsUi.setLook(wlCertificateAlias);
    FormData fdlCertificateAlias = new FormData();
    fdlCertificateAlias.left = new FormAttachment(0, 0);
    fdlCertificateAlias.top = new FormAttachment(wKeyPassword, margin);
    fdlCertificateAlias.right = new FormAttachment(middle, -margin);
    wlCertificateAlias.setLayoutData(fdlCertificateAlias);

    wCertificateAlias = new TextVar(variables, gSSLTrustStore, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wCertificateAlias);
    wCertificateAlias.setToolTipText(
        BaseMessages.getString(PKG, "RestConnectionEditor.CertificateAlias.Tooltip"));
    FormData fdCertificateAlias = new FormData();
    fdCertificateAlias.left = new FormAttachment(middle, 0);
    fdCertificateAlias.top = new FormAttachment(wKeyPassword, margin);
    fdCertificateAlias.right = new FormAttachment(100, 0);
    wCertificateAlias.setLayoutData(fdCertificateAlias);

    FormData fdSSLTrustStore = new FormData();
    fdSSLTrustStore.left = new FormAttachment(0, 0);
    fdSSLTrustStore.right = new FormAttachment(100, 0);
    fdSSLTrustStore.top = new FormAttachment(gUrl, margin);
    fdSSLTrustStore.bottom = new FormAttachment(100, -margin);
    gSSLTrustStore.setLayoutData(fdSSLTrustStore);
    // end SSL group

    CTabItem wHeadersTabItem = new CTabItem(wTabFolder, SWT.NONE);
    wHeadersTabItem.setFont(GuiResource.getInstance().getFontDefault());
    wHeadersTabItem.setText(BaseMessages.getString(PKG, "RestConnectionEditor.Tab.Headers.Title"));

    Composite wHeadersInner = new Composite(wTabFolder, SWT.NONE);
    FormLayout headersLayout = new FormLayout();
    headersLayout.marginWidth = PropsUi.getFormMargin();
    headersLayout.marginHeight = PropsUi.getFormMargin();
    wHeadersInner.setLayout(headersLayout);
    PropsUi.setLook(wHeadersInner);
    buildHeadersWidgets(wHeadersInner);
    wHeadersTabItem.setControl(wHeadersInner);

    CTabItem wAdvancedTabItem = new CTabItem(wTabFolder, SWT.NONE);
    wAdvancedTabItem.setFont(GuiResource.getInstance().getFontDefault());
    wAdvancedTabItem.setText(
        BaseMessages.getString(PKG, "RestConnectionEditor.Tab.Advanced.Title"));

    Composite wAdvInner = new Composite(wTabFolder, SWT.NONE);
    FormLayout advLayout = new FormLayout();
    advLayout.marginWidth = PropsUi.getFormMargin();
    advLayout.marginHeight = PropsUi.getFormMargin();
    wAdvInner.setLayout(advLayout);
    PropsUi.setLook(wAdvInner);
    buildAdvancedWidgets(wAdvInner);
    wAdvancedTabItem.setControl(wAdvInner);

    CTabItem wPaginationTabItem = new CTabItem(wTabFolder, SWT.NONE);
    wPaginationTabItem.setFont(GuiResource.getInstance().getFontDefault());
    wPaginationTabItem.setText(
        BaseMessages.getString(PKG, "RestConnectionEditor.Tab.Pagination.Title"));

    // Scrolled: with the items and total count rows the tab no longer fits a small editor.
    // Vertical only: the info text wraps, so the height depends on the width it gets.
    ScrolledComposite wsPag = new ScrolledComposite(wTabFolder, SWT.V_SCROLL);
    Composite wPagInner = new Composite(wsPag, SWT.NONE);
    FormLayout pagLayout = new FormLayout();
    pagLayout.marginWidth = PropsUi.getFormMargin();
    pagLayout.marginHeight = PropsUi.getFormMargin();
    wPagInner.setLayout(pagLayout);
    PropsUi.setLook(wPagInner);
    buildPaginationWidgets(wPagInner);
    wsPag.setContent(wPagInner);
    wsPag.setExpandHorizontal(true);
    wsPag.setExpandVertical(true);
    wsPag.addListener(
        SWT.Resize,
        e -> wsPag.setMinHeight(wPagInner.computeSize(wsPag.getClientArea().width, SWT.DEFAULT).y));
    wPaginationTabItem.setControl(wsPag);

    // Add spaces on the tab items, also when the editor is not shown in a dialog
    //
    BaseDialog.addSpacesOnTabs(wTabFolder);

    wTabFolder.setSelection(wConnectionTabItem);

    setWidgetsContent();

    wsAuthComp.setExpandHorizontal(true);
    wsAuthComp.setExpandVertical(true);
    Rectangle authCompBounds = wAuthComp.getBounds();
    wsAuthComp.setMinSize(authCompBounds.width, authCompBounds.height);

    Control[] controls = {
      wName,
      wBaseUrl,
      wTestUrl,
      wAuthComp,
      wAuthType,
      wTrustStoreFile,
      wTrustStorePassword,
      wKeyStoreFile,
      wKeyStorePassword,
      wKeyStoreType,
      wKeyPassword,
      wCertificateAlias,
      wConnectTimeout,
      wReadTimeout,
      wProxyScheme,
      wProxyHost,
      wProxyPort,
      wProxyUsername,
      wProxyPassword,
      wNonProxyHosts,
      wPaginationType,
      wPageParamName,
      wOffsetParamName,
      wLimitParamName,
      wDefaultLimit,
      wCursorJsonPath,
      wCursorXPath,
      wNextPageUrlJsonPath,
      wNextPageUrlXPath,
      wFirstPageNumber,
      wPageSizeParamName,
      wItemsJsonPath,
      wItemsXPath,
      wTotalCountJsonPath,
      wTotalCountXPath
    };
    enableControls(controls);
  }

  /** Builds the table of headers sent on every request (issue #9551) on the Headers tab. */
  private void buildHeadersWidgets(Composite p) {
    Label wlInfo = new Label(p, SWT.LEFT | SWT.WRAP);
    wlInfo.setText(BaseMessages.getString(PKG, "RestConnectionEditor.Headers.Info"));
    PropsUi.setLook(wlInfo);
    FormData fdlInfo = new FormData();
    fdlInfo.left = new FormAttachment(0, 0);
    fdlInfo.right = new FormAttachment(100, 0);
    fdlInfo.top = new FormAttachment(0, margin);
    wlInfo.setLayoutData(fdlInfo);

    ColumnInfo nameColumn =
        new ColumnInfo(
            BaseMessages.getString(PKG, "RestConnectionEditor.Headers.Column.Name"),
            ColumnInfo.COLUMN_TYPE_TEXT,
            false,
            false);
    nameColumn.setUsingVariables(true);
    ColumnInfo valueColumn =
        new ColumnInfo(
            BaseMessages.getString(PKG, "RestConnectionEditor.Headers.Column.Value"),
            ColumnInfo.COLUMN_TYPE_TEXT,
            false,
            false);
    valueColumn.setUsingVariables(true);

    wHeaders =
        new TableView(
            variables,
            p,
            SWT.BORDER | SWT.FULL_SELECTION | SWT.MULTI,
            new ColumnInfo[] {nameColumn, valueColumn},
            1,
            e -> markChangedIfUserEdit(),
            PropsUi.getInstance());
    FormData fdHeaders = new FormData();
    fdHeaders.left = new FormAttachment(0, 0);
    fdHeaders.right = new FormAttachment(100, 0);
    fdHeaders.top = new FormAttachment(wlInfo, margin);
    fdHeaders.bottom = new FormAttachment(100, -margin);
    wHeaders.setLayoutData(fdHeaders);
  }

  /** Builds the timeout and proxy settings on the dedicated Advanced tab. */
  private void buildAdvancedWidgets(Composite p) {
    Group gTimeouts = new Group(p, SWT.SHADOW_ETCHED_IN);
    gTimeouts.setText(BaseMessages.getString(PKG, "RestConnectionEditor.Timeouts.Group.Label"));
    PropsUi.setLook(gTimeouts);
    FormLayout timeoutLayout = new FormLayout();
    timeoutLayout.marginWidth = PropsUi.getFormMargin();
    timeoutLayout.marginHeight = PropsUi.getFormMargin();
    gTimeouts.setLayout(timeoutLayout);
    FormData fdTimeouts = new FormData();
    fdTimeouts.left = new FormAttachment(0, margin);
    fdTimeouts.right = new FormAttachment(100, -margin);
    fdTimeouts.top = new FormAttachment(0, margin);
    gTimeouts.setLayoutData(fdTimeouts);

    wConnectTimeout =
        addLabelledField(gTimeouts, null, "RestConnectionEditor.ConnectTimeout.Label", false);
    wReadTimeout =
        addLabelledField(
            gTimeouts, wConnectTimeout, "RestConnectionEditor.ReadTimeout.Label", false);

    Group gProxy = new Group(p, SWT.SHADOW_ETCHED_IN);
    gProxy.setText(BaseMessages.getString(PKG, "RestConnectionEditor.Proxy.Group.Label"));
    PropsUi.setLook(gProxy);
    FormLayout proxyLayout = new FormLayout();
    proxyLayout.marginWidth = PropsUi.getFormMargin();
    proxyLayout.marginHeight = PropsUi.getFormMargin();
    gProxy.setLayout(proxyLayout);
    FormData fdProxy = new FormData();
    fdProxy.left = new FormAttachment(0, margin);
    fdProxy.right = new FormAttachment(100, -margin);
    fdProxy.top = new FormAttachment(gTimeouts, margin);
    gProxy.setLayoutData(fdProxy);

    Label wlProxyScheme = new Label(gProxy, SWT.RIGHT);
    wlProxyScheme.setText(BaseMessages.getString(PKG, "RestConnectionEditor.ProxyScheme.Label"));
    PropsUi.setLook(wlProxyScheme);
    FormData fdlProxyScheme = new FormData();
    fdlProxyScheme.top = new FormAttachment(0, margin);
    fdlProxyScheme.left = new FormAttachment(0, margin);
    fdlProxyScheme.right = new FormAttachment(middle, -margin);
    wlProxyScheme.setLayoutData(fdlProxyScheme);

    wProxyScheme = new ComboVar(variables, gProxy, SWT.BORDER);
    PropsUi.setLook(wProxyScheme);
    wProxyScheme.setItems(new String[] {"http", "https"});
    FormData fdProxyScheme = new FormData();
    fdProxyScheme.top = new FormAttachment(wlProxyScheme, 0, SWT.CENTER);
    fdProxyScheme.left = new FormAttachment(middle, margin);
    fdProxyScheme.right = new FormAttachment(100, -margin);
    wProxyScheme.setLayoutData(fdProxyScheme);
    wProxyScheme.addListener(SWT.Modify, e -> markChangedIfUserEdit());

    wProxyHost =
        addLabelledField(gProxy, wProxyScheme, "RestConnectionEditor.ProxyHost.Label", false);
    wProxyPort =
        addLabelledField(gProxy, wProxyHost, "RestConnectionEditor.ProxyPort.Label", false);
    wProxyUsername =
        addLabelledField(gProxy, wProxyPort, "RestConnectionEditor.ProxyUsername.Label", false);
    wProxyPassword =
        addLabelledField(gProxy, wProxyUsername, "RestConnectionEditor.ProxyPassword.Label", true);
    wNonProxyHosts =
        addLabelledField(gProxy, wProxyPassword, "RestConnectionEditor.NonProxyHosts.Label", false);
  }

  /**
   * Adds a label and an entry field below {@code above}, or at the top of {@code parent} when that
   * is null. Returns the field so it can anchor the next one.
   */
  private TextVar addLabelledField(
      Composite parent, Control above, String labelKey, boolean password) {
    Label label = new Label(parent, SWT.RIGHT);
    label.setText(BaseMessages.getString(PKG, labelKey));
    PropsUi.setLook(label);
    FormData fdLabel = new FormData();
    fdLabel.top = above == null ? new FormAttachment(0, margin) : new FormAttachment(above, margin);
    fdLabel.left = new FormAttachment(0, margin);
    fdLabel.right = new FormAttachment(middle, -margin);
    label.setLayoutData(fdLabel);

    TextVar field =
        password
            ? new PasswordTextVar(variables, parent, SWT.SINGLE | SWT.LEFT | SWT.BORDER)
            : new TextVar(variables, parent, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(field);
    FormData fdField = new FormData();
    fdField.top = new FormAttachment(label, 0, SWT.CENTER);
    fdField.left = new FormAttachment(middle, margin);
    fdField.right = new FormAttachment(100, -margin);
    field.setLayoutData(fdField);
    field.addListener(SWT.Modify, e -> markChangedIfUserEdit());
    return field;
  }

  /** Builds paging settings on the dedicated Pagination tab. */
  private void buildPaginationWidgets(Composite p) {
    Label wlInfo = new Label(p, SWT.LEFT | SWT.WRAP);
    wlInfo.setText(BaseMessages.getString(PKG, "RestConnectionEditor.Pagination.Info"));
    PropsUi.setLook(wlInfo);
    FormData fdi = new FormData();
    fdi.left = new FormAttachment(0, margin);
    fdi.right = new FormAttachment(100, -margin);
    fdi.top = new FormAttachment(0, margin);
    wlInfo.setLayoutData(fdi);

    Control lastControl = wlInfo;

    Label wlPaginationType = new Label(p, SWT.RIGHT);
    wlPaginationType.setText(
        BaseMessages.getString(PKG, "RestConnectionEditor.Pagination.Type.Label"));
    PropsUi.setLook(wlPaginationType);
    FormData fdlType = new FormData();
    fdlType.top = new FormAttachment(lastControl, margin);
    fdlType.left = new FormAttachment(0, margin);
    fdlType.right = new FormAttachment(middle, -margin);
    wlPaginationType.setLayoutData(fdlType);

    wPaginationType = new ComboVar(variables, p, SWT.READ_ONLY | SWT.BORDER);
    PropsUi.setLook(wPaginationType);
    wPaginationType.setItems(
        Arrays.stream(RestPaginationType.values()).map(Enum::name).toArray(String[]::new));
    FormData fdType = new FormData();
    fdType.top = new FormAttachment(wlPaginationType, 0, SWT.CENTER);
    fdType.left = new FormAttachment(middle, margin);
    fdType.right = new FormAttachment(100, -margin);
    wPaginationType.setLayoutData(fdType);
    wPaginationType.addListener(
        SWT.Selection,
        e -> {
          markChangedIfUserEdit();
          refreshPaginationSensitiveFields();
        });
    lastControl = wPaginationType;

    Label wlPage = new Label(p, SWT.RIGHT);
    wlPage.setText(BaseMessages.getString(PKG, "RestConnectionEditor.Pagination.PageParam.Label"));
    PropsUi.setLook(wlPage);
    FormData fdLP = new FormData();
    fdLP.top = new FormAttachment(lastControl, margin);
    fdLP.left = new FormAttachment(0, margin);
    fdLP.right = new FormAttachment(middle, -margin);
    wlPage.setLayoutData(fdLP);

    wPageParamName = new TextVar(variables, p, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wPageParamName);
    wPageParamName.setToolTipText(
        BaseMessages.getString(PKG, "RestConnectionEditor.Pagination.PageParam.Tooltip"));
    FormData fdP = new FormData();
    fdP.top = new FormAttachment(wlPage, 0, SWT.CENTER);
    fdP.left = new FormAttachment(middle, margin);
    fdP.right = new FormAttachment(100, -margin);
    wPageParamName.setLayoutData(fdP);
    lastControl = wPageParamName;

    wFirstPageNumber =
        addPaginationTextRow(
            p,
            lastControl,
            "RestConnectionEditor.Pagination.FirstPage.Label",
            "RestConnectionEditor.Pagination.FirstPage.Tooltip");
    lastControl = wFirstPageNumber;

    wPageSizeParamName =
        addPaginationTextRow(
            p,
            lastControl,
            "RestConnectionEditor.Pagination.PageSizeParam.Label",
            "RestConnectionEditor.Pagination.PageSizeParam.Tooltip");
    lastControl = wPageSizeParamName;

    Label wlOff = new Label(p, SWT.RIGHT);
    wlOff.setText(BaseMessages.getString(PKG, "RestConnectionEditor.Pagination.OffsetParam.Label"));
    PropsUi.setLook(wlOff);
    FormData fdLOff = new FormData();
    fdLOff.top = new FormAttachment(lastControl, margin);
    fdLOff.left = new FormAttachment(0, margin);
    fdLOff.right = new FormAttachment(middle, -margin);
    wlOff.setLayoutData(fdLOff);

    wOffsetParamName = new TextVar(variables, p, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wOffsetParamName);
    FormData fdOff = new FormData();
    fdOff.top = new FormAttachment(wlOff, 0, SWT.CENTER);
    fdOff.left = new FormAttachment(middle, margin);
    fdOff.right = new FormAttachment(100, -margin);
    wOffsetParamName.setLayoutData(fdOff);
    lastControl = wOffsetParamName;

    Label wlLim = new Label(p, SWT.RIGHT);
    wlLim.setText(BaseMessages.getString(PKG, "RestConnectionEditor.Pagination.LimitParam.Label"));
    PropsUi.setLook(wlLim);
    FormData fdLL = new FormData();
    fdLL.top = new FormAttachment(lastControl, margin);
    fdLL.left = new FormAttachment(0, margin);
    fdLL.right = new FormAttachment(middle, -margin);
    wlLim.setLayoutData(fdLL);

    wLimitParamName = new TextVar(variables, p, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wLimitParamName);
    FormData fdL = new FormData();
    fdL.top = new FormAttachment(wlLim, 0, SWT.CENTER);
    fdL.left = new FormAttachment(middle, margin);
    fdL.right = new FormAttachment(100, -margin);
    wLimitParamName.setLayoutData(fdL);
    lastControl = wLimitParamName;

    Label wlDef = new Label(p, SWT.RIGHT);
    wlDef.setText(
        BaseMessages.getString(PKG, "RestConnectionEditor.Pagination.DefaultLimit.Label"));
    PropsUi.setLook(wlDef);
    wlDef.setToolTipText(
        BaseMessages.getString(PKG, "RestConnectionEditor.Pagination.DefaultLimit.Tooltip"));
    FormData fdLD = new FormData();
    fdLD.top = new FormAttachment(lastControl, margin);
    fdLD.left = new FormAttachment(0, margin);
    fdLD.right = new FormAttachment(middle, -margin);
    wlDef.setLayoutData(fdLD);

    wDefaultLimit = new TextVar(variables, p, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wDefaultLimit);
    wDefaultLimit.setToolTipText(wlDef.getToolTipText());
    FormData fdDef = new FormData();
    fdDef.top = new FormAttachment(wlDef, 0, SWT.CENTER);
    fdDef.left = new FormAttachment(middle, margin);
    fdDef.right = new FormAttachment(100, -margin);
    wDefaultLimit.setLayoutData(fdDef);
    lastControl = wDefaultLimit;

    Label wlCj = new Label(p, SWT.RIGHT);
    wlCj.setText(BaseMessages.getString(PKG, "RestConnectionEditor.Pagination.CursorJson.Label"));
    PropsUi.setLook(wlCj);
    FormData fdLCj = new FormData();
    fdLCj.top = new FormAttachment(lastControl, margin);
    fdLCj.left = new FormAttachment(0, margin);
    fdLCj.right = new FormAttachment(middle, -margin);
    wlCj.setLayoutData(fdLCj);

    wCursorJsonPath = new TextVar(variables, p, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wCursorJsonPath);
    FormData fdCj = new FormData();
    fdCj.top = new FormAttachment(wlCj, 0, SWT.CENTER);
    fdCj.left = new FormAttachment(middle, margin);
    fdCj.right = new FormAttachment(100, -margin);
    wCursorJsonPath.setLayoutData(fdCj);
    lastControl = wCursorJsonPath;

    Label wlCx = new Label(p, SWT.RIGHT);
    wlCx.setText(BaseMessages.getString(PKG, "RestConnectionEditor.Pagination.CursorXPath.Label"));
    PropsUi.setLook(wlCx);
    FormData fdLX = new FormData();
    fdLX.top = new FormAttachment(lastControl, margin);
    fdLX.left = new FormAttachment(0, margin);
    fdLX.right = new FormAttachment(middle, -margin);
    wlCx.setLayoutData(fdLX);

    wCursorXPath = new TextVar(variables, p, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wCursorXPath);
    FormData fdX = new FormData();
    fdX.top = new FormAttachment(wlCx, 0, SWT.CENTER);
    fdX.left = new FormAttachment(middle, margin);
    fdX.right = new FormAttachment(100, -margin);
    wCursorXPath.setLayoutData(fdX);
    lastControl = wCursorXPath;

    Label wlNu = new Label(p, SWT.RIGHT);
    wlNu.setText(BaseMessages.getString(PKG, "RestConnectionEditor.Pagination.NextUrlJson.Label"));
    PropsUi.setLook(wlNu);
    FormData fdLNu = new FormData();
    fdLNu.top = new FormAttachment(lastControl, margin);
    fdLNu.left = new FormAttachment(0, margin);
    fdLNu.right = new FormAttachment(middle, -margin);
    wlNu.setLayoutData(fdLNu);

    wNextPageUrlJsonPath = new TextVar(variables, p, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wNextPageUrlJsonPath);
    FormData fdNu = new FormData();
    fdNu.top = new FormAttachment(wlNu, 0, SWT.CENTER);
    fdNu.left = new FormAttachment(middle, margin);
    fdNu.right = new FormAttachment(100, -margin);
    wNextPageUrlJsonPath.setLayoutData(fdNu);
    lastControl = wNextPageUrlJsonPath;

    Label wlNx = new Label(p, SWT.RIGHT);
    wlNx.setText(BaseMessages.getString(PKG, "RestConnectionEditor.Pagination.NextUrlXPath.Label"));
    PropsUi.setLook(wlNx);
    FormData fdLNx = new FormData();
    fdLNx.top = new FormAttachment(lastControl, margin);
    fdLNx.left = new FormAttachment(0, margin);
    fdLNx.right = new FormAttachment(middle, -margin);
    wlNx.setLayoutData(fdLNx);

    wNextPageUrlXPath = new TextVar(variables, p, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wNextPageUrlXPath);
    FormData fdNx = new FormData();
    fdNx.top = new FormAttachment(wlNx, 0, SWT.CENTER);
    fdNx.left = new FormAttachment(middle, margin);
    fdNx.right = new FormAttachment(100, -margin);
    wNextPageUrlXPath.setLayoutData(fdNx);
    lastControl = wNextPageUrlXPath;

    wItemsJsonPath =
        addPaginationTextRow(
            p,
            lastControl,
            "RestConnectionEditor.Pagination.ItemsJson.Label",
            "RestConnectionEditor.Pagination.ItemsJson.Tooltip");
    wItemsXPath =
        addPaginationTextRow(
            p,
            wItemsJsonPath,
            "RestConnectionEditor.Pagination.ItemsXPath.Label",
            "RestConnectionEditor.Pagination.ItemsXPath.Tooltip");
    wTotalCountJsonPath =
        addPaginationTextRow(
            p,
            wItemsXPath,
            "RestConnectionEditor.Pagination.TotalCountJson.Label",
            "RestConnectionEditor.Pagination.TotalCountJson.Tooltip");
    wTotalCountXPath =
        addPaginationTextRow(
            p,
            wTotalCountJsonPath,
            "RestConnectionEditor.Pagination.TotalCountXPath.Label",
            "RestConnectionEditor.Pagination.TotalCountXPath.Tooltip");

    refreshPaginationSensitiveFields();
  }

  /** One label and text field below {@code above} on the Pagination tab. */
  private TextVar addPaginationTextRow(
      Composite p, Control above, String labelKey, String toolTipKey) {
    Label label = new Label(p, SWT.RIGHT);
    label.setText(BaseMessages.getString(PKG, labelKey));
    label.setToolTipText(BaseMessages.getString(PKG, toolTipKey));
    PropsUi.setLook(label);
    FormData fdLabel = new FormData();
    fdLabel.top = new FormAttachment(above, margin);
    fdLabel.left = new FormAttachment(0, margin);
    fdLabel.right = new FormAttachment(middle, -margin);
    label.setLayoutData(fdLabel);

    TextVar text = new TextVar(variables, p, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(text);
    text.setToolTipText(label.getToolTipText());
    FormData fdText = new FormData();
    fdText.top = new FormAttachment(label, 0, SWT.CENTER);
    fdText.left = new FormAttachment(middle, margin);
    fdText.right = new FormAttachment(100, -margin);
    text.setLayoutData(fdText);
    return text;
  }

  private void refreshPaginationSensitiveFields() {
    if (wPaginationType == null || wPaginationType.isDisposed()) {
      return;
    }
    RestPaginationType t;
    try {
      t = RestPaginationType.valueOf(wPaginationType.getText());
    } catch (IllegalArgumentException ex) {
      t = RestPaginationType.NONE;
    }
    boolean bodyCursor = RestPaginationType.BODY_CURSOR.equals(t);
    boolean headerCursor = RestPaginationType.HEADER_CURSOR.equals(t);
    boolean bodyNextUrl = RestPaginationType.BODY_NEXT_URL.equals(t);
    boolean pageOrCursor =
        RestPaginationType.PAGE_NUMBER.equals(t)
            || RestPaginationType.CURSOR.equals(t)
            || bodyCursor
            || headerCursor;
    boolean offset = RestPaginationType.OFFSET_LIMIT.equals(t);
    boolean cursor = RestPaginationType.CURSOR.equals(t) || bodyCursor || headerCursor;
    boolean page = RestPaginationType.PAGE_NUMBER.equals(t);
    boolean limitBatch = offset || bodyCursor || headerCursor;
    // The modes that stop on an empty page, and so can use an items path or a total count.
    boolean itemsStop = offset || page || RestPaginationType.CURSOR.equals(t);

    wPageParamName.setEnabled(pageOrCursor);
    wOffsetParamName.setEnabled(offset);
    wLimitParamName.setEnabled(limitBatch);
    // The default batch size is also the page size that PAGE_NUMBER sends.
    wDefaultLimit.setEnabled(limitBatch || page);
    wCursorJsonPath.setEnabled(cursor);
    wCursorXPath.setEnabled(cursor);
    wNextPageUrlJsonPath.setEnabled(bodyNextUrl);
    wNextPageUrlXPath.setEnabled(bodyNextUrl);
    wFirstPageNumber.setEnabled(page);
    wPageSizeParamName.setEnabled(page);
    wItemsJsonPath.setEnabled(itemsStop);
    wItemsXPath.setEnabled(itemsStop);
    wTotalCountJsonPath.setEnabled(itemsStop);
    wTotalCountXPath.setEnabled(itemsStop);
  }

  private static int parseUnsignedIntSafe(String text) {
    if (StringUtils.isEmpty(Const.trim(text))) {
      return 0;
    }
    try {
      return Math.max(0, Integer.parseInt(Const.trim(text)));
    } catch (NumberFormatException e) {
      return 0;
    }
  }

  private void enableControls(Control[] controls) {
    for (Control control : controls) {
      if (control == null || control.isDisposed()) {
        continue;
      }
      control.addListener(SWT.Modify, e -> markChangedIfUserEdit());
      control.addListener(SWT.Selection, e -> markChangedIfUserEdit());
    }
  }

  /** Marks the editor as changed only for user-driven edits. */
  private void markChangedIfUserEdit() {
    if (!loadingContent) {
      setChanged();
    }
  }

  private void clearAuthComp() {
    for (Control child : wAuthComp.getChildren()) {
      child.dispose();
    }
  }

  private void addNoAuthFields() {
    clearAuthComp();

    refreshAuthLayout();
  }

  private void addBasicAuthFields() {
    clearAuthComp();

    Label wlUsername = new Label(wAuthComp, SWT.RIGHT);
    PropsUi.setLook(wlUsername);
    wlUsername.setText(BaseMessages.getString(PKG, "RestConnectionEditor.Basic.Username"));
    FormData fdlUsername = new FormData();
    fdlUsername.top = new FormAttachment(0, margin);
    fdlUsername.left = new FormAttachment(0, 0);
    fdlUsername.right = new FormAttachment(middle, -margin);
    wlUsername.setLayoutData(fdlUsername);

    wUsername = new TextVar(variables, wAuthComp, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wUsername);
    FormData fdUsername = new FormData();
    fdUsername.top = new FormAttachment(wlUsername, 0, SWT.CENTER);
    fdUsername.left = new FormAttachment(middle, 0);
    fdUsername.right = new FormAttachment(95, 0);
    wUsername.setLayoutData(fdUsername);
    lastControl = wUsername;

    Label wlPassword = new Label(wAuthComp, SWT.RIGHT);
    PropsUi.setLook(wlPassword);
    wlPassword.setText(BaseMessages.getString(PKG, "RestConnectionEditor.Basic.Password"));

    wPassword = new PasswordTextVar(variables, wAuthComp, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wPassword);
    FormData fdPassword = new FormData();
    fdPassword.top = new FormAttachment(lastControl, margin);
    fdPassword.left = new FormAttachment(middle, 0);
    fdPassword.right = new FormAttachment(95, 0);
    wPassword.setLayoutData(fdPassword);

    FormData fdlPassword = new FormData();
    fdlPassword.top = new FormAttachment(wPassword, 0, SWT.CENTER);
    fdlPassword.left = new FormAttachment(0, 0);
    fdlPassword.right = new FormAttachment(middle, -margin);
    wlPassword.setLayoutData(fdlPassword);

    Label wlPreemptive = new Label(wAuthComp, SWT.RIGHT);
    wlPreemptive.setText(BaseMessages.getString(PKG, "RestConnectionEditor.Basic.Preemptive"));
    PropsUi.setLook(wlPreemptive);

    wPreemptiveBasicAuth = new Button(wAuthComp, SWT.CHECK);
    PropsUi.setLook(wPreemptiveBasicAuth);
    wPreemptiveBasicAuth.setToolTipText(
        BaseMessages.getString(PKG, "RestConnectionEditor.Basic.Preemptive.Tooltip"));
    FormData fdPreemptive = new FormData();
    fdPreemptive.top = new FormAttachment(wPassword, margin);
    fdPreemptive.left = new FormAttachment(middle, 0);
    fdPreemptive.right = new FormAttachment(95, 0);
    wPreemptiveBasicAuth.setLayoutData(fdPreemptive);

    FormData fdlPreemptive = new FormData();
    fdlPreemptive.top = new FormAttachment(wPreemptiveBasicAuth, 0, SWT.CENTER);
    fdlPreemptive.left = new FormAttachment(0, 0);
    fdlPreemptive.right = new FormAttachment(middle, -margin);
    wlPreemptive.setLayoutData(fdlPreemptive);
    wPreemptiveBasicAuth.setSelection(metadata.isPreemptiveBasicAuth());
    wPreemptiveBasicAuth.addListener(SWT.Selection, e -> markChangedIfUserEdit());

    Control[] controls = {wUsername, wPassword};
    enableControls(controls);
    refreshAuthLayout();
  }

  /** Six rows, same field-to-field chaining as the other panes. */
  /**
   * Reads top to bottom the way the flow runs: describe the client, then authorize, then the
   * refresh token that authorizing produced. The token sits below the button because that is where
   * it comes from — putting it above would suggest it is something you are expected to supply.
   */
  private void addOAuth2Fields() {
    clearAuthComp();

    wOauth2TokenUrl = (TextVar) oauthRow("RestConnectionEditor.OAuth2.TokenUrl", null, false);
    wOauth2AuthorizationUrl =
        (TextVar) oauthRow("RestConnectionEditor.OAuth2.AuthorizationUrl", wOauth2TokenUrl, false);
    wOauth2RedirectUri =
        (TextVar)
            oauthRow("RestConnectionEditor.OAuth2.RedirectUri", wOauth2AuthorizationUrl, false);

    wOauth2Grant = new ComboVar(variables, wAuthComp, SWT.READ_ONLY | SWT.BORDER);
    wOauth2Grant.setItems(
        new String[] {
          RestOAuth2Grant.CLIENT_CREDENTIALS.name(), RestOAuth2Grant.REFRESH_TOKEN.name()
        });
    layoutOauthRow("RestConnectionEditor.OAuth2.Grant", wOauth2Grant, wOauth2RedirectUri);

    wOauth2ClientId =
        (TextVar) oauthRow("RestConnectionEditor.OAuth2.ClientId", wOauth2Grant, false);
    wOauth2ClientSecret =
        (PasswordTextVar)
            oauthRow("RestConnectionEditor.OAuth2.ClientSecret", wOauth2ClientId, true);
    wOauth2Scope =
        (TextVar) oauthRow("RestConnectionEditor.OAuth2.Scope", wOauth2ClientSecret, false);

    // Checkbox row: chained to the field above, label centred on it, like every other row here.
    Label wlInBody = new Label(wAuthComp, SWT.RIGHT);
    wlInBody.setText(BaseMessages.getString(PKG, "RestConnectionEditor.OAuth2.CredentialsInBody"));
    PropsUi.setLook(wlInBody);
    wOauth2CredentialsInBody = new Button(wAuthComp, SWT.CHECK);
    PropsUi.setLook(wOauth2CredentialsInBody);
    wOauth2CredentialsInBody.setToolTipText(
        BaseMessages.getString(PKG, "RestConnectionEditor.OAuth2.CredentialsInBody.Tooltip"));
    FormData fdInBody = new FormData();
    fdInBody.top = new FormAttachment(wOauth2Scope, margin);
    fdInBody.left = new FormAttachment(middle, 0);
    wOauth2CredentialsInBody.setLayoutData(fdInBody);
    FormData fdlInBody = new FormData();
    fdlInBody.top = new FormAttachment(wOauth2CredentialsInBody, 0, SWT.CENTER);
    fdlInBody.left = new FormAttachment(0, 0);
    fdlInBody.right = new FormAttachment(middle, -margin);
    wlInBody.setLayoutData(fdlInBody);
    wOauth2CredentialsInBody.addListener(SWT.Selection, e -> markChangedIfUserEdit());

    wOauth2Authorize = new Button(wAuthComp, SWT.PUSH);
    wOauth2Authorize.setText(BaseMessages.getString(PKG, "RestConnectionEditor.OAuth2.Authorize"));
    wOauth2Authorize.setToolTipText(
        BaseMessages.getString(PKG, "RestConnectionEditor.OAuth2.Authorize.Tooltip"));
    PropsUi.setLook(wOauth2Authorize);
    FormData fdAuthorize = new FormData();
    fdAuthorize.top = new FormAttachment(wOauth2CredentialsInBody, margin * 2);
    fdAuthorize.left = new FormAttachment(middle, 0);
    wOauth2Authorize.setLayoutData(fdAuthorize);
    wOauth2Authorize.addListener(SWT.Selection, e -> authorizeOAuth2());

    // Below the button: this is what authorizing hands back.
    wOauth2RefreshToken =
        (PasswordTextVar)
            oauthRow("RestConnectionEditor.OAuth2.RefreshToken", wOauth2Authorize, true);

    enableControls(new Control[] {wOauth2TokenUrl, wOauth2ClientId, wOauth2ClientSecret});
    refreshAuthLayout();
  }

  /**
   * The interactive half of OAuth 2 (issue #6595): send the user to the authorization server, take
   * the code they bring back, and exchange it for a refresh token that pipelines can then use
   * unattended. Consent happens once, here, rather than on every run.
   */
  private void authorizeOAuth2() {
    try {
      RestConnection scratch = new RestConnection(hopGui.getVariables());
      getWidgetsContent(scratch);
      RestClientSettings settings = scratch.createClientSettings();

      RestOAuth2Pkce pkce = RestOAuth2Pkce.generate();
      String authorizationUrl = pkce.authorizationUrl(settings, false);

      String code = promptForAuthorizationCode(authorizationUrl);
      if (code == null) {
        return; // cancelled
      }

      RestOAuth2TokenProvider.AuthorizationResult result =
          RestOAuth2TokenProvider.exchangeAuthorizationCode(settings, code, pkce.codeVerifier());

      // The refresh token is the durable half; switching the grant means the connection is ready
      // to run without anyone visiting a browser again.
      wOauth2RefreshToken.setText(Const.NVL(result.refreshToken(), ""));
      wOauth2Grant.setText(RestOAuth2Grant.REFRESH_TOKEN.name());
      markChangedIfUserEdit();

      MessageBox done = new MessageBox(getShell(), SWT.OK | SWT.ICON_INFORMATION);
      done.setText(BaseMessages.getString(PKG, "RestConnectionEditor.OAuth2.Authorized.Title"));
      done.setMessage(BaseMessages.getString(PKG, "RestConnectionEditor.OAuth2.Authorized"));
      done.open();
    } catch (Exception e) {
      new ErrorDialog(
          getShell(),
          BaseMessages.getString(PKG, "RestConnectionEditor.OAuth2.AuthorizeFailed.Title"),
          BaseMessages.getString(PKG, "RestConnectionEditor.OAuth2.AuthorizeFailed"),
          e);
    }
  }

  /**
   * Shows the authorization URL, offers to open it, and takes the code back. A pasted code rather
   * than a loopback listener: Hop cannot assume it may bind a port, and many providers only allow
   * redirect URIs that were registered with them in advance.
   *
   * @return the code, or {@code null} if the user cancelled
   */
  private String promptForAuthorizationCode(String authorizationUrl) {
    Shell dialog = new Shell(getShell(), SWT.DIALOG_TRIM | SWT.APPLICATION_MODAL | SWT.RESIZE);
    dialog.setText(BaseMessages.getString(PKG, "RestConnectionEditor.OAuth2.Authorize.Title"));
    dialog.setLayout(new FormLayout());
    PropsUi.setLook(dialog);

    Label wlInfo = new Label(dialog, SWT.WRAP);
    wlInfo.setText(BaseMessages.getString(PKG, "RestConnectionEditor.OAuth2.Authorize.Info"));
    PropsUi.setLook(wlInfo);
    FormData fdlInfo = new FormData();
    fdlInfo.top = new FormAttachment(0, margin);
    fdlInfo.left = new FormAttachment(0, margin);
    fdlInfo.right = new FormAttachment(100, -margin);
    wlInfo.setLayoutData(fdlInfo);

    Text wUrl = new Text(dialog, SWT.MULTI | SWT.BORDER | SWT.WRAP | SWT.V_SCROLL);
    wUrl.setText(authorizationUrl);
    wUrl.setEditable(false);
    PropsUi.setLook(wUrl);
    FormData fdUrl = new FormData();
    fdUrl.top = new FormAttachment(wlInfo, margin);
    fdUrl.left = new FormAttachment(0, margin);
    fdUrl.right = new FormAttachment(100, -margin);
    fdUrl.height = 80;
    wUrl.setLayoutData(fdUrl);

    Button wOpen = new Button(dialog, SWT.PUSH);
    wOpen.setText(BaseMessages.getString(PKG, "RestConnectionEditor.OAuth2.OpenBrowser"));
    PropsUi.setLook(wOpen);
    FormData fdOpen = new FormData();
    fdOpen.top = new FormAttachment(wUrl, margin);
    fdOpen.left = new FormAttachment(0, margin);
    wOpen.setLayoutData(fdOpen);
    wOpen.addListener(SWT.Selection, e -> openInBrowser(authorizationUrl));

    Label wlCode = new Label(dialog, SWT.LEFT);
    wlCode.setText(BaseMessages.getString(PKG, "RestConnectionEditor.OAuth2.Code"));
    PropsUi.setLook(wlCode);
    FormData fdlCode = new FormData();
    fdlCode.top = new FormAttachment(wOpen, margin * 2);
    fdlCode.left = new FormAttachment(0, margin);
    wlCode.setLayoutData(fdlCode);

    Text wCode = new Text(dialog, SWT.SINGLE | SWT.BORDER);
    PropsUi.setLook(wCode);
    FormData fdCode = new FormData();
    fdCode.top = new FormAttachment(wlCode, margin);
    fdCode.left = new FormAttachment(0, margin);
    fdCode.right = new FormAttachment(100, -margin);
    wCode.setLayoutData(fdCode);

    Button wOk = new Button(dialog, SWT.PUSH);
    wOk.setText(BaseMessages.getString(PKG, "System.Button.OK"));
    Button wCancel = new Button(dialog, SWT.PUSH);
    wCancel.setText(BaseMessages.getString(PKG, "System.Button.Cancel"));
    BaseTransformDialog.positionBottomButtons(dialog, new Button[] {wOk, wCancel}, margin, wCode);

    String[] answer = new String[1];
    wOk.addListener(
        SWT.Selection,
        e -> {
          answer[0] = wCode.getText();
          dialog.dispose();
        });
    wCancel.addListener(SWT.Selection, e -> dialog.dispose());

    dialog.setSize(650, 380);
    dialog.open();
    while (!dialog.isDisposed()) {
      if (!getShell().getDisplay().readAndDispatch()) {
        getShell().getDisplay().sleep();
      }
    }
    return Utils.isEmpty(answer[0]) ? null : answer[0];
  }

  /** Hands the URL to the desktop's browser. */
  private void openInBrowser(String url) {
    try {
      // Program.launch handles the per-platform detail SWT already knows about, so there is no
      // need for the os.name switch and Runtime.exec that this would otherwise take.
      if (!org.eclipse.swt.program.Program.launch(url)) {
        throw new HopException("No application is registered to open a URL on this system");
      }
    } catch (Exception e) {
      new ErrorDialog(
          getShell(),
          BaseMessages.getString(PKG, "RestConnectionEditor.OAuth2.AuthorizeFailed.Title"),
          BaseMessages.getString(PKG, "RestConnectionEditor.OAuth2.OpenBrowserFailed"),
          e);
    }
  }

  /** One labelled row in the OAuth pane, chained under the control above it. */
  private Control oauthRow(String labelKey, Control above, boolean secret) {
    Control field =
        secret
            ? new PasswordTextVar(variables, wAuthComp, SWT.SINGLE | SWT.LEFT | SWT.BORDER)
            : new TextVar(variables, wAuthComp, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(field);
    layoutOauthRow(labelKey, field, above);
    return field;
  }

  private void layoutOauthRow(String labelKey, Control field, Control above) {
    Label label = new Label(wAuthComp, SWT.RIGHT);
    label.setText(BaseMessages.getString(PKG, labelKey));
    PropsUi.setLook(label);

    FormData fdField = new FormData();
    fdField.top = above == null ? new FormAttachment(0, margin) : new FormAttachment(above, margin);
    fdField.left = new FormAttachment(middle, 0);
    fdField.right = new FormAttachment(95, 0);
    field.setLayoutData(fdField);

    FormData fdLabel = new FormData();
    fdLabel.top = new FormAttachment(field, 0, SWT.CENTER);
    fdLabel.left = new FormAttachment(0, 0);
    fdLabel.right = new FormAttachment(middle, -margin);
    label.setLayoutData(fdLabel);
  }

  private void addBearerFields() {
    clearAuthComp();

    Label wlBearer = new Label(wAuthComp, SWT.RIGHT);
    PropsUi.setLook(wlBearer);
    wlBearer.setText(BaseMessages.getString(PKG, "RestConnectionEditor.Bearer.Token"));
    FormData fdlBearer = new FormData();
    fdlBearer.top = new FormAttachment(0, margin);
    fdlBearer.left = new FormAttachment(0, 0);
    fdlBearer.right = new FormAttachment(middle, -margin);
    wlBearer.setLayoutData(fdlBearer);

    wBearerValue = new PasswordTextVar(variables, wAuthComp, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wBearerValue);
    FormData fdBearer = new FormData();
    fdBearer.top = new FormAttachment(wlBearer, 0, SWT.CENTER);
    fdBearer.left = new FormAttachment(middle, 0);
    fdBearer.right = new FormAttachment(95, 0);
    wBearerValue.setLayoutData(fdBearer);

    Control[] controls = {wBearerValue};
    enableControls(controls);
    refreshAuthLayout();
  }

  private void addApiKeyFields() {
    clearAuthComp();

    Label wlAuthorizationName = new Label(wAuthComp, SWT.RIGHT);
    PropsUi.setLook(wlAuthorizationName);
    wlAuthorizationName.setText(
        BaseMessages.getString(PKG, "RestConnectionEditor.API.AuthorizationName"));
    FormData fdlAuthorizationName = new FormData();
    fdlAuthorizationName.top = new FormAttachment(0, margin);
    fdlAuthorizationName.left = new FormAttachment(0, 0);
    fdlAuthorizationName.right = new FormAttachment(middle, -margin);
    wlAuthorizationName.setLayoutData(fdlAuthorizationName);

    wAuthorizationName = new TextVar(variables, wAuthComp, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wAuthorizationName);
    FormData fdAuthorizationName = new FormData();
    fdAuthorizationName.top = new FormAttachment(wlAuthorizationName, 0, SWT.CENTER);
    fdAuthorizationName.left = new FormAttachment(middle, 0);
    fdAuthorizationName.right = new FormAttachment(95, 0);
    wAuthorizationName.setLayoutData(fdAuthorizationName);
    lastControl = wAuthorizationName;

    // Field chained to the field above, label centred on it - see addBasicAuthFields().
    Label wlAuthorizationPrefix = new Label(wAuthComp, SWT.RIGHT);
    PropsUi.setLook(wlAuthorizationPrefix);
    wlAuthorizationPrefix.setText(
        BaseMessages.getString(PKG, "RestConnectionEditor.API.AuthorizationPrefix"));

    wAuthorizationPrefix = new TextVar(variables, wAuthComp, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wAuthorizationPrefix);
    FormData fdAuthorizationPrefix = new FormData();
    fdAuthorizationPrefix.top = new FormAttachment(lastControl, margin);
    fdAuthorizationPrefix.left = new FormAttachment(middle, 0);
    fdAuthorizationPrefix.right = new FormAttachment(95, 0);
    wAuthorizationPrefix.setLayoutData(fdAuthorizationPrefix);

    FormData fdlAuthorizationPrefix = new FormData();
    fdlAuthorizationPrefix.top = new FormAttachment(wAuthorizationPrefix, 0, SWT.CENTER);
    fdlAuthorizationPrefix.left = new FormAttachment(0, 0);
    fdlAuthorizationPrefix.right = new FormAttachment(middle, -margin);
    wlAuthorizationPrefix.setLayoutData(fdlAuthorizationPrefix);
    lastControl = wAuthorizationPrefix;

    Label wlAuthorizationValue = new Label(wAuthComp, SWT.RIGHT);
    PropsUi.setLook(wlAuthorizationValue);
    wlAuthorizationValue.setText(
        BaseMessages.getString(PKG, "RestConnectionEditor.API.AuthorizationValue"));

    wAuthorizationValue =
        new PasswordTextVar(variables, wAuthComp, SWT.SINGLE | SWT.LEFT | SWT.BORDER);
    PropsUi.setLook(wAuthorizationValue);
    FormData fdAuthorizationValue = new FormData();
    fdAuthorizationValue.top = new FormAttachment(lastControl, margin);
    fdAuthorizationValue.left = new FormAttachment(middle, 0);
    fdAuthorizationValue.right = new FormAttachment(95, 0);
    wAuthorizationValue.setLayoutData(fdAuthorizationValue);

    FormData fdlAuthorizationValue = new FormData();
    fdlAuthorizationValue.top = new FormAttachment(wAuthorizationValue, 0, SWT.CENTER);
    fdlAuthorizationValue.left = new FormAttachment(0, 0);
    fdlAuthorizationValue.right = new FormAttachment(middle, -margin);
    wlAuthorizationValue.setLayoutData(fdlAuthorizationValue);

    Control[] controls = {wAuthorizationName, wAuthorizationPrefix, wAuthorizationValue};
    enableControls(controls);
    refreshAuthLayout();
  }

  @Override
  public Button[] createButtonsForButtonBar(Composite composite) {
    Button wTest = new Button(composite, SWT.PUSH);
    wTest.setText(BaseMessages.getString(PKG, "System.Button.Test"));
    wTest.addListener(SWT.Selection, e -> test());

    return new Button[] {wTest};
  }

  private void test() {
    IVariables vars = hopGui.getVariables();
    RestConnection restConnection = new RestConnection(vars);

    // The same widget-to-metadata copy the editor uses when saving. This used to be a second,
    // hand-written copy of a subset of the fields, which meant the test button quietly ignored the
    // proxy, the timeouts and the preemptive setting: a connection that only works through a proxy
    // reported a failure, and one whose proxy was wrong reported success. Anything added to the
    // editor from now on is covered here for free.
    getWidgetsContent(restConnection);

    if (StringUtils.isEmpty(restConnection.getTestUrl())) {
      restConnection.setTestUrl(restConnection.getBaseUrl());
    }

    try {
      restConnection.testConnection();
      MessageBox box = new MessageBox(hopGui.getShell(), SWT.OK | SWT.ICON_INFORMATION);
      box.setText("OK");
      String message =
          BaseMessages.getString(PKG, "RestConnectionEditor.ConnectionTestSuccess") + Const.CR;
      message += Const.CR;
      message += "URL : " + vars.resolve(restConnection.getTestUrl());
      if (!StringUtils.isEmpty(restConnection.getProxyHost())) {
        message += Const.CR;
        message +=
            "Proxy : "
                + vars.resolve(Const.NVL(restConnection.getProxyScheme(), "http"))
                + "://"
                + vars.resolve(restConnection.getProxyHost())
                + ":"
                + vars.resolve(Const.NVL(restConnection.getProxyPort(), ""));
      }
      box.setMessage(message);
      box.open();
    } catch (Exception e) {
      new ErrorDialog(
          hopGui.getShell(),
          "Error",
          "Error connecting to REST URL : " + vars.resolve(restConnection.getTestUrl()),
          e);
    }
  }

  /** Copies metadata values to widgets and rebuilds auth-specific controls as needed. */
  @Override
  public void setWidgetsContent() {
    loadingContent = true;
    try {
      // backwards compatibility: if we have authorization header values but no Auth Type,
      // consider this to be an API Key auth
      if (!StringUtils.isEmpty(metadata.getAuthorizationHeaderName())
          && !StringUtils.isEmpty(metadata.getAuthorizationHeaderValue())
          && StringUtils.isEmpty(metadata.getAuthType())) {
        metadata.setAuthType(API_KEY);
      }

      wName.setText(Const.NVL(metadata.getName(), ""));
      wBaseUrl.setText(Const.NVL(metadata.getBaseUrl(), ""));
      wTestUrl.setText(Const.NVL(metadata.getTestUrl(), ""));

      wTrustStoreFile.setText(Const.NVL(metadata.getTrustStoreFile(), ""));
      wTrustStorePassword.setText(Const.NVL(metadata.getTrustStorePassword(), ""));
      wIgnoreSsl.setSelection(metadata.isIgnoreSsl());

      wKeyStoreFile.setText(Const.NVL(metadata.getKeyStoreFile(), ""));
      wKeyStorePassword.setText(Const.NVL(metadata.getKeyStorePassword(), ""));
      wKeyStoreType.setText(Const.NVL(metadata.getKeyStoreType(), "PKCS12"));
      wKeyPassword.setText(Const.NVL(metadata.getKeyPassword(), ""));
      wCertificateAlias.setText(Const.NVL(metadata.getCertificateAlias(), ""));

      wConnectTimeout.setText(Const.NVL(metadata.getConnectTimeout(), ""));
      wReadTimeout.setText(Const.NVL(metadata.getReadTimeout(), ""));
      wProxyScheme.setText(Const.NVL(metadata.getProxyScheme(), ""));
      wProxyHost.setText(Const.NVL(metadata.getProxyHost(), ""));
      wProxyPort.setText(Const.NVL(metadata.getProxyPort(), ""));
      wProxyUsername.setText(Const.NVL(metadata.getProxyUsername(), ""));
      wProxyPassword.setText(Const.NVL(metadata.getProxyPassword(), ""));
      wNonProxyHosts.setText(Const.NVL(metadata.getNonProxyHosts(), ""));

      wHeaders.removeAll();
      if (metadata.getHeaders() != null) {
        for (RestConnectionHeader header : metadata.getHeaders()) {
          if (header == null) {
            continue;
          }
          TableItem item = new TableItem(wHeaders.table, SWT.NONE);
          item.setText(1, Const.NVL(header.getName(), ""));
          item.setText(2, Const.NVL(header.getValue(), ""));
        }
      }
      wHeaders.removeEmptyRows();
      wHeaders.setRowNums();
      wHeaders.optimizeTableView();

      if (StringUtils.isEmpty(metadata.getAuthType())
          || CERTIFICATE.equals(metadata.getAuthType())) {
        metadata.setAuthType(NO_AUTH);
        wAuthType.select(0);
      } else {
        wAuthType.select(Arrays.asList(AUTH_TYPES).indexOf(metadata.getAuthType()));
      }
      switch (metadata.getAuthType()) {
        case BASIC -> {
          addBasicAuthFields();
          wUsername.setText(Const.NVL(metadata.getUsername(), ""));
          wPassword.setText(Const.NVL(metadata.getPassword(), ""));
          // Loaded here as well as when the pane is built: the pane only reads the metadata
          // because addBasicAuthFields() happens to rebuild it from scratch every time, which is
          // not something the rest of this method relies on.
          wPreemptiveBasicAuth.setSelection(metadata.isPreemptiveBasicAuth());
        }
        case BEARER -> {
          addBearerFields();
          wBearerValue.setText(metadata.getBearerToken());
        }
        case OAUTH2 -> {
          addOAuth2Fields();
          wOauth2TokenUrl.setText(Const.NVL(metadata.getOauth2TokenUrl(), ""));
          wOauth2Grant.setText(
              metadata.getOauth2Grant() == null
                  ? RestOAuth2Grant.CLIENT_CREDENTIALS.name()
                  : metadata.getOauth2Grant().name());
          wOauth2ClientId.setText(Const.NVL(metadata.getOauth2ClientId(), ""));
          wOauth2ClientSecret.setText(Const.NVL(metadata.getOauth2ClientSecret(), ""));
          wOauth2RefreshToken.setText(Const.NVL(metadata.getOauth2RefreshToken(), ""));
          wOauth2Scope.setText(Const.NVL(metadata.getOauth2Scope(), ""));
          wOauth2CredentialsInBody.setSelection(metadata.isOauth2CredentialsInBody());
          wOauth2AuthorizationUrl.setText(Const.NVL(metadata.getOauth2AuthorizationUrl(), ""));
          wOauth2RedirectUri.setText(Const.NVL(metadata.getOauth2RedirectUri(), ""));
        }
        case API_KEY -> {
          addApiKeyFields();
          wAuthorizationName.setText(Const.NVL(metadata.getAuthorizationHeaderName(), ""));
          wAuthorizationPrefix.setText(Const.NVL(metadata.getAuthorizationPrefix(), ""));
          wAuthorizationValue.setText(Const.NVL(metadata.getAuthorizationHeaderValue(), ""));
        }
        default -> {
          // ignore
        }
      }

      RestPaginationType pag =
          metadata.getPaginationType() == null
              ? RestPaginationType.NONE
              : metadata.getPaginationType();
      String[] items = wPaginationType.getItems();
      int idx = Arrays.asList(items).indexOf(pag.name());
      if (idx >= 0) {
        wPaginationType.select(idx);
      }

      wPageParamName.setText(Const.NVL(metadata.getPageParamName(), ""));
      wOffsetParamName.setText(Const.NVL(metadata.getOffsetParamName(), ""));
      wLimitParamName.setText(Const.NVL(metadata.getLimitParamName(), ""));
      if (metadata.getDefaultLimit() > 0) {
        wDefaultLimit.setText(Integer.toString(metadata.getDefaultLimit()));
      } else {
        wDefaultLimit.setText("");
      }
      wCursorJsonPath.setText(Const.NVL(metadata.getCursorJsonPath(), ""));
      wCursorXPath.setText(Const.NVL(metadata.getCursorXPath(), ""));
      wNextPageUrlJsonPath.setText(Const.NVL(metadata.getNextPageUrlJsonPath(), ""));
      wNextPageUrlXPath.setText(Const.NVL(metadata.getNextPageUrlXPath(), ""));
      wFirstPageNumber.setText(Const.NVL(metadata.getFirstPageNumber(), ""));
      wPageSizeParamName.setText(Const.NVL(metadata.getPageSizeParamName(), ""));
      wItemsJsonPath.setText(Const.NVL(metadata.getItemsJsonPath(), ""));
      wItemsXPath.setText(Const.NVL(metadata.getItemsXPath(), ""));
      wTotalCountJsonPath.setText(Const.NVL(metadata.getTotalCountJsonPath(), ""));
      wTotalCountXPath.setText(Const.NVL(metadata.getTotalCountXPath(), ""));

      refreshPaginationSensitiveFields();
    } finally {
      loadingContent = false;
    }
  }

  /** Copies current widget values back into the given metadata object. */
  @Override
  public void getWidgetsContent(RestConnection connection) {
    connection.setName(wName.getText());
    connection.setBaseUrl(wBaseUrl.getText());
    connection.setTestUrl(wTestUrl.getText());

    connection.setTrustStoreFile(wTrustStoreFile.getText());
    connection.setTrustStorePassword(wTrustStorePassword.getText());
    connection.setIgnoreSsl(wIgnoreSsl.getSelection());

    connection.setKeyStoreFile(wKeyStoreFile.getText());
    connection.setKeyStorePassword(wKeyStorePassword.getText());
    connection.setKeyStoreType(wKeyStoreType.getText());
    connection.setKeyPassword(wKeyPassword.getText());
    connection.setCertificateAlias(wCertificateAlias.getText());

    connection.setConnectTimeout(wConnectTimeout.getText());
    connection.setReadTimeout(wReadTimeout.getText());
    connection.setProxyScheme(wProxyScheme.getText());
    connection.setProxyHost(wProxyHost.getText());
    connection.setProxyPort(wProxyPort.getText());
    connection.setProxyUsername(wProxyUsername.getText());
    connection.setProxyPassword(wProxyPassword.getText());
    connection.setNonProxyHosts(wNonProxyHosts.getText());

    List<RestConnectionHeader> headers = new ArrayList<>();
    for (TableItem item : wHeaders.getNonEmptyItems()) {
      headers.add(new RestConnectionHeader(item.getText(1), item.getText(2)));
    }
    connection.setHeaders(headers);

    connection.setAuthType(wAuthType.getText());
    if (wAuthType.getText().equals(BASIC)) {
      connection.setUsername(wUsername.getText());
      connection.setPassword(wPassword.getText());
      if (wPreemptiveBasicAuth != null && !wPreemptiveBasicAuth.isDisposed()) {
        connection.setPreemptiveBasicAuth(wPreemptiveBasicAuth.getSelection());
      }
    } else if (wAuthType.getText().equals(BEARER)) {
      connection.setBearerToken(wBearerValue.getText());
    } else if (wAuthType.getText().equals(OAUTH2)) {
      connection.setOauth2TokenUrl(wOauth2TokenUrl.getText());
      try {
        connection.setOauth2Grant(RestOAuth2Grant.valueOf(wOauth2Grant.getText()));
      } catch (IllegalArgumentException ex) {
        connection.setOauth2Grant(RestOAuth2Grant.CLIENT_CREDENTIALS);
      }
      connection.setOauth2ClientId(wOauth2ClientId.getText());
      connection.setOauth2ClientSecret(wOauth2ClientSecret.getText());
      connection.setOauth2RefreshToken(wOauth2RefreshToken.getText());
      connection.setOauth2Scope(wOauth2Scope.getText());
      connection.setOauth2CredentialsInBody(wOauth2CredentialsInBody.getSelection());
      connection.setOauth2AuthorizationUrl(wOauth2AuthorizationUrl.getText());
      connection.setOauth2RedirectUri(wOauth2RedirectUri.getText());
    } else if (wAuthType.getText().equals(API_KEY)) {
      connection.setAuthorizationHeaderName(wAuthorizationName.getText());
      connection.setAuthorizationPrefix(wAuthorizationPrefix.getText());
      connection.setAuthorizationHeaderValue(wAuthorizationValue.getText());
    }
    // Note: Certificate auth doesn't have additional fields in auth section

    RestPaginationType pType;
    try {
      pType = RestPaginationType.valueOf(wPaginationType.getText());
    } catch (IllegalArgumentException ex) {
      pType = RestPaginationType.NONE;
    }
    connection.setPaginationType(pType);
    connection.setPageParamName(wPageParamName.getText());
    connection.setOffsetParamName(wOffsetParamName.getText());
    connection.setLimitParamName(wLimitParamName.getText());
    connection.setDefaultLimit(parseUnsignedIntSafe(wDefaultLimit.getText()));
    connection.setCursorJsonPath(wCursorJsonPath.getText());
    connection.setCursorXPath(wCursorXPath.getText());
    connection.setNextPageUrlJsonPath(wNextPageUrlJsonPath.getText());
    connection.setNextPageUrlXPath(wNextPageUrlXPath.getText());
    connection.setFirstPageNumber(wFirstPageNumber.getText());
    connection.setPageSizeParamName(wPageSizeParamName.getText());
    connection.setItemsJsonPath(wItemsJsonPath.getText());
    connection.setItemsXPath(wItemsXPath.getText());
    connection.setTotalCountJsonPath(wTotalCountJsonPath.getText());
    connection.setTotalCountXPath(wTotalCountXPath.getText());
  }

  @Override
  public boolean setFocus() {
    if (wName == null || wName.isDisposed()) {
      return false;
    }
    return wName.setFocus();
  }

  private void activateTrustStoreFields() {
    wTrustStoreFile.setEnabled(!wIgnoreSsl.getSelection());
    wbTrustStoreFile.setEnabled(!wIgnoreSsl.getSelection());
    wTrustStorePassword.setEnabled(!wIgnoreSsl.getSelection());
  }

  /** Reflows the dynamic auth area and updates parent layouts after auth UI changes. */
  private void refreshAuthLayout() {
    wAuthComp.layout(true, true);
    wAuthComp.pack(true);
    wAuthComp.redraw();

    wsAuthComp.setContent(wAuthComp);
    wsAuthComp.setMinSize(wAuthComp.computeSize(SWT.DEFAULT, SWT.DEFAULT, true));
    wsAuthComp.layout(true, true);

    gAuth.layout(true, true);
    gAuth.getParent().layout(true, true);
  }
}
