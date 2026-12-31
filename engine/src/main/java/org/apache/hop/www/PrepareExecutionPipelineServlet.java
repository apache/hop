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

package org.apache.hop.www;

import static java.nio.charset.StandardCharsets.UTF_8;

import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.Serial;
import java.net.URLEncoder;
import org.apache.hop.core.Const;
import org.apache.hop.core.annotations.HopServerServlet;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.pipeline.Pipeline;
import org.apache.hop.pipeline.PipelineConfiguration;
import org.apache.hop.pipeline.PipelineExecutionConfiguration;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.owasp.encoder.Encode;

@HopServerServlet(id = "prepareExec", name = "Prepare the execution of a pipeline")
public class PrepareExecutionPipelineServlet extends BaseHttpServlet implements IHopServerPlugin {
  private static final Class<?> PKG = PrepareExecutionPipelineServlet.class;
  private static final String CONST_NAME = "?name=";
  private static final String CONST_HEADER_CLOSE = "</H1>";
  private static final String CONST_HEADER_OPEN = "<H1>";
  private static final String CONST_LINK_OPEN = "<a href=\"";
  private static final String CONST_LINK_CLOSE = "</a><p>";
  private static final String CONST_CLOSE_TAG = "\">";
  @Serial private static final long serialVersionUID = 3634806745372015720L;
  public static final String CONTEXT_PATH = "/hop/prepareExec";

  public PrepareExecutionPipelineServlet() {}

  public PrepareExecutionPipelineServlet(PipelineMap pipelineMap) {
    super(pipelineMap);
  }

  @Override
  public void doGet(HttpServletRequest request, HttpServletResponse response)
      throws ServletException, IOException {
    if (isJettyMode() && !request.getContextPath().startsWith(CONTEXT_PATH)) {
      return;
    }
    if (refuseIfShuttingDown(response)) {
      return;
    }

    if (log.isDebug()) {
      logDebug(
          BaseMessages.getString(
              PKG, "PrepareExecutionPipelineServlet.PipelinePrepareExecutionRequested"));
    }

    String pipelineName = request.getParameter("name");
    String id = request.getParameter("id");
    boolean useXML = "Y".equalsIgnoreCase(request.getParameter("xml"));
    boolean useJson = isJsonRequest(request);

    response.setStatus(HttpServletResponse.SC_OK);

    PrintWriter out = getSafeWriter(response);
    if (out == null) {
      return;
    }
    if (useXML) {
      response.setContentType("text/xml");
      response.setCharacterEncoding(Const.UTF_8);
      out.print(XmlHandler.getXmlHeader(Const.UTF_8));
    } else if (useJson) {
      response.setContentType("application/json");
      response.setCharacterEncoding(Const.UTF_8);
    } else {
      response.setContentType("text/html;charset=UTF-8");

      out.println("<HTML>");
      out.println("<HEAD>");
      out.println(
          "<TITLE>"
              + BaseMessages.getString(
                  PKG, "PrepareExecutionPipelineServlet.PipelinePrepareExecution")
              + "</TITLE>");
      out.println(
          "<META http-equiv=\"Refresh\" content=\"2;url="
              + convertContextPath(GetPipelineStatusServlet.CONTEXT_PATH)
              + CONST_NAME
              + URLEncoder.encode(pipelineName, UTF_8)
              + CONST_CLOSE_TAG);
      out.println("<META http-equiv=\"Content-Type\" content=\"text/html; charset=UTF-8\">");
      out.println(
          "<link rel=\"icon\" type=\"image/svg+xml\" href=\""
              + getStaticPath(request, CONTEXT_PATH)
              + "/images/favicon.svg\">");
      out.println("</HEAD>");
      out.println("<BODY>");
    }

    try {
      // ID is optional...
      //
      IPipelineEngine<PipelineMeta> pipeline;
      HopServerObjectEntry entry;
      if (Utils.isEmpty(id)) {
        // get the first pipeline that matches...
        //
        entry = getPipelineMap().getFirstServerObjectEntry(pipelineName);
        if (entry == null) {
          pipeline = null;
        } else {
          id = entry.getId();
          pipeline = getPipelineMap().getPipeline(entry);
        }
      } else {
        // Take the ID into account!
        //
        entry = new HopServerObjectEntry(pipelineName, id);
        pipeline = getPipelineMap().getPipeline(entry);
      }

      PipelineConfiguration pipelineConfiguration = getPipelineMap().getConfiguration(entry);

      if (pipeline != null && pipelineConfiguration != null) {
        PipelineExecutionConfiguration executionConfiguration =
            pipelineConfiguration.getPipelineExecutionConfiguration();
        // Set the appropriate logging, variables, arguments, replay date, ...
        // etc.
        pipeline.setVariables(executionConfiguration.getVariablesMap());
        pipeline.setPreviousResult(executionConfiguration.getPreviousResult());

        try {
          if (pipeline instanceof Pipeline localPipeline) {
            // A stop from before this start, while the pipeline waited, is not meant for this run
            localPipeline.setStopped(false);
          }
          pipeline.prepareExecution();

          if (useXML) {
            out.println(WebResult.OK.getXml());
          } else if (useJson) {
            out.println(WebResult.OK.getJson());
          } else {
            out.println(
                CONST_HEADER_OPEN
                    + Encode.forHtml(
                        BaseMessages.getString(
                            PKG, "PrepareExecutionPipelineServlet.PipelinePrepared", pipelineName))
                    + CONST_HEADER_CLOSE);
            out.println(
                CONST_LINK_OPEN
                    + convertContextPath(GetPipelineStatusServlet.CONTEXT_PATH)
                    + CONST_NAME
                    + URLEncoder.encode(pipelineName, UTF_8)
                    + "&id="
                    + URLEncoder.encode(id, UTF_8)
                    + CONST_CLOSE_TAG
                    + BaseMessages.getString(PKG, "PipelineStatusServlet.BackToPipelineStatusPage")
                    + CONST_LINK_CLOSE);
          }
        } catch (Throwable e) {
          String logText =
              HopLogStore.getAppender()
                  .getBuffer(pipeline.getLogChannel().getLogChannelId(), true)
                  .toString();
          String errorMsg =
              BaseMessages.getString(
                  PKG,
                  "PrepareExecutionPipelineServlet.Error.PipelineInitFailed",
                  Const.CR
                      + logText
                      + Const.CR
                      + Const.getSimpleStackTrace(e)
                      + Const.CR
                      + Const.getStackTracker(e));
          if (useXML) {
            out.println(new WebResult(WebResult.STRING_ERROR, errorMsg).getXml());
          } else if (useJson) {
            out.println(new WebResult(WebResult.STRING_ERROR, errorMsg).getJson());
          } else {
            out.println(
                CONST_HEADER_OPEN
                    + Encode.forHtml(
                        BaseMessages.getString(
                            PKG,
                            "PrepareExecutionPipelineServlet.Log.PipelineNotInit",
                            pipelineName))
                    + CONST_HEADER_CLOSE);
            out.println("<pre>");
            out.println(Encode.forHtml(logText));
            out.println(Encode.forHtml(Const.getStackTracker(e)));
            out.println("</pre>");
            out.println(
                CONST_LINK_OPEN
                    + convertContextPath(GetPipelineStatusServlet.CONTEXT_PATH)
                    + CONST_NAME
                    + URLEncoder.encode(pipelineName, UTF_8)
                    + "&id="
                    + URLEncoder.encode(id, UTF_8)
                    + CONST_CLOSE_TAG
                    + BaseMessages.getString(PKG, "PipelineStatusServlet.BackToPipelineStatusPage")
                    + CONST_LINK_CLOSE);
            response.setStatus(HttpServletResponse.SC_BAD_REQUEST);
          }
        }
      } else {
        String notFoundMsg =
            BaseMessages.getString(
                PKG, "PipelineStatusServlet.Log.CoundNotFindSpecPipeline", pipelineName);
        if (useXML) {
          out.println(new WebResult(WebResult.STRING_ERROR, notFoundMsg).getXml());
        } else if (useJson) {
          out.println(new WebResult(WebResult.STRING_ERROR, notFoundMsg).getJson());
        } else {
          out.println(
              CONST_HEADER_OPEN
                  + Encode.forHtml(
                      BaseMessages.getString(
                          PKG, "PipelineStatusServlet.Log.CoundNotFindPipeline", pipelineName))
                  + CONST_HEADER_CLOSE);
          out.println(
              CONST_LINK_OPEN
                  + convertContextPath(GetStatusServlet.CONTEXT_PATH)
                  + CONST_CLOSE_TAG
                  + BaseMessages.getString(PKG, "PipelineStatusServlet.BackToStatusPage")
                  + CONST_LINK_CLOSE);
          response.setStatus(HttpServletResponse.SC_BAD_REQUEST);
        }
      }
    } catch (Exception ex) {
      String errorMsg =
          BaseMessages.getString(
              PKG,
              "PrepareExecutionPipelineServlet.Error.UnexpectedError",
              Const.CR + Const.getStackTracker(ex));
      if (useXML) {
        out.println(new WebResult(WebResult.STRING_ERROR, errorMsg).getXml());
      } else if (useJson) {
        out.println(new WebResult(WebResult.STRING_ERROR, errorMsg).getJson());
      } else {
        out.println("<p>");
        out.println("<pre>");
        out.println(Encode.forHtml(Const.getStackTracker(ex)));
        out.println("</pre>");
        response.setStatus(HttpServletResponse.SC_BAD_REQUEST);
      }
    }

    if (!useXML && !useJson) {
      out.println("<p>");
      out.println("</BODY>");
      out.println("</HTML>");
    }
  }

  public String toString() {
    return "Start pipeline";
  }

  @Override
  public String getService() {
    return CONTEXT_PATH + " (" + this + ")";
  }

  @Override
  public String getContextPath() {
    return CONTEXT_PATH;
  }
}
