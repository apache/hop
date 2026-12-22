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

package org.apache.hop.workflow.actions.shell;

import com.google.common.annotations.VisibleForTesting;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.List;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.Const;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.Result;
import org.apache.hop.core.ResultFile;
import org.apache.hop.core.RowMetaAndData;
import org.apache.hop.core.annotations.Action;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.file.IHasFilename;
import org.apache.hop.core.logging.FileLoggingEventListener;
import org.apache.hop.core.logging.HopLogStore;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.util.StreamLogger;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.execution.context.ExecutionAttributes;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.metadata.serializer.xml.ILegacyXml;
import org.apache.hop.resource.ResourceEntry;
import org.apache.hop.resource.ResourceEntry.ResourceType;
import org.apache.hop.resource.ResourceReference;
import org.apache.hop.workflow.WorkflowMeta;
import org.apache.hop.workflow.action.ActionBase;
import org.apache.hop.workflow.action.validator.AbstractFileValidator;
import org.apache.hop.workflow.action.validator.ActionValidatorUtils;
import org.apache.hop.workflow.action.validator.AndValidator;
import org.apache.hop.workflow.action.validator.ValidatorContext;
import org.w3c.dom.Node;

/** Shell type of Workflow Entry. You can define shell scripts to be executed in a Workflow. */
@Action(
    id = "SHELL",
    name = "i18n::ActionShell.Name",
    description = "i18n::ActionShell.Description",
    image = "shell.svg",
    categoryDescription = "i18n:org.apache.hop.workflow:ActionCategory.Category.Scripting",
    keywords = "i18n::ActionShell.keyword",
    documentationUrl = "/workflow/actions/shell.html")
@SuppressWarnings("java:S1104")
@Getter
@Setter
public class ActionShell extends ActionBase implements ILegacyXml {
  public static class ShellArgument implements ILegacyXml {
    @HopMetadataProperty(key = "value")
    private String value;

    @HopMetadataProperty(key = "hidden")
    private boolean hidden;

    public ShellArgument() {
      this("", false);
    }

    public ShellArgument(String value, boolean hidden) {
      this.value = value;
      this.hidden = hidden;
    }

    public String getValue() {
      return value;
    }

    public void setValue(String value) {
      this.value = value;
    }

    public boolean isHidden() {
      return hidden;
    }

    public void setHidden(boolean hidden) {
      this.hidden = hidden;
    }

    @Override
    public void convertLegacyXml(Node node) {
      if (XmlHandler.getSubNode(node, "value") == null) {
        String text = XmlHandler.getNodeValue(node);
        if (text != null) {
          this.value = text;
        }
      }
    }
  }

  private static final Class<?> PKG = ActionShell.class;
  public static final String CONST_JAVA_IO_TMPDIR = "java.io.tmpdir";
  public static final String CONST_WINDOWS_95 = "Windows 95";
  public static final String CONST_WINDOWS = "Windows";

  @HopMetadataProperty(key = "filename")
  private String filename;

  @HopMetadataProperty(key = "work_directory")
  private String workDirectory;

  @HopMetadataProperty(groupKey = "arguments", key = "argument")
  public List<ShellArgument> arguments;

  @HopMetadataProperty(key = "arg_from_previous")
  public boolean argFromPrevious;

  @HopMetadataProperty(key = "set_logfile")
  public boolean setLogfile;

  @HopMetadataProperty(key = "logfile")
  public String logfile;

  @HopMetadataProperty(key = "logext")
  public String logext;

  @HopMetadataProperty(key = "add_date")
  public boolean addDate;

  @HopMetadataProperty(key = "add_time")
  public boolean addTime;

  @HopMetadataProperty(key = "loglevel")
  public String logFileLevel;

  @HopMetadataProperty(key = "exec_per_row")
  public boolean execPerRow;

  @HopMetadataProperty(key = "set_append_logfile")
  public boolean setAppendLogfile;

  @HopMetadataProperty(key = "insertScript")
  public boolean insertScript;

  @HopMetadataProperty(key = "script")
  public String script;

  public ActionShell(String name) {
    super(name, "");
  }

  public ActionShell() {
    this("");
    clear();
  }

  @Override
  public void convertLegacyXml(Node node) throws HopException {
    if (node == null) {
      return;
    }
    // Backward compatibility with legacy argument0, argument1... tags
    int argnr = 0;
    while (XmlHandler.getTagValue(node, "argument" + argnr) != null) {
      if (arguments == null) {
        arguments = new ArrayList<>();
      }
      arguments.add(new ShellArgument(XmlHandler.getTagValue(node, "argument" + argnr), false));
      argnr++;
    }
  }

  @Override
  public void clear() {
    super.clear();

    filename = null;
    workDirectory = null;
    arguments = null;
    argFromPrevious = false;
    addDate = false;
    addTime = false;
    logfile = null;
    logext = null;
    setLogfile = false;
    execPerRow = false;
    setAppendLogfile = false;
    insertScript = false;
    script = null;
  }

  @Override
  public String getRealFilename() {
    return resolve(getFilename());
  }

  public String getLogFilename() {
    String retval = "";
    if (setLogfile) {
      retval += logfile == null ? "" : logfile;
      Calendar cal = Calendar.getInstance();
      if (addDate) {
        SimpleDateFormat sdf = new SimpleDateFormat("yyyyMMdd");
        retval += "_" + sdf.format(cal.getTime());
      }
      if (addTime) {
        SimpleDateFormat sdf = new SimpleDateFormat("HHmmss");
        retval += "_" + sdf.format(cal.getTime());
      }
      if (!Utils.isEmpty(logext)) {
        retval += "." + logext;
      }
    }
    return retval;
  }

  @Override
  public Result execute(Result result, int nr) throws HopException {
    // Execution attributes
    java.util.Map<String, Object> attributes = new java.util.LinkedHashMap<>();
    attributes.put("hop.action.shell.inline_script", insertScript);
    attributes.put("hop.action.shell.per_row", execPerRow);
    attributes.put("hop.action.shell.arguments_from_previous", argFromPrevious);
    attributes.put(
        "hop.action.shell.configured_argument_count",
        (long) (arguments == null ? 0 : arguments.size()));
    ExecutionAttributes.merge(this, attributes);

    FileLoggingEventListener loggingEventListener = null;
    LogLevel shellLogLevel = parentWorkflow.getLogLevel();
    if (setLogfile) {
      String realLogFilename = resolve(getLogFilename());
      // We need to check here the log filename
      // if we do not have one, we must fail
      if (Utils.isEmpty(realLogFilename)) {
        logError(BaseMessages.getString(PKG, "ActionShell.Exception.LogFilenameMissing"));
        result.setNrErrors(1);
        result.setResult(false);
        return result;
      }

      try {
        loggingEventListener =
            new FileLoggingEventListener(getLogChannelId(), realLogFilename, setAppendLogfile);
        HopLogStore.getAppender().addLoggingEventListener(loggingEventListener);
      } catch (HopException e) {
        logError(
            BaseMessages.getString(
                PKG, "ActionShell.Error.UnableopenAppenderFile", getLogFilename(), e.toString()));
        logError(Const.getStackTracker(e));
        result.setNrErrors(1);
        result.setResult(false);
        return result;
      }
      shellLogLevel = LogLevel.getLogLevelForCode(logFileLevel);
    }

    setLogLevel(shellLogLevel);

    result.setEntryNr(nr);

    // "Translate" the arguments for later
    String[] substArgs = null;
    boolean[] hiddenArgs = null;
    if (arguments != null) {
      substArgs = new String[arguments.size()];
      hiddenArgs = new boolean[arguments.size()];
      for (int idx = 0; idx < arguments.size(); idx++) {
        ShellArgument arg = arguments.get(idx);
        substArgs[idx] = resolve(arg.getValue());
        hiddenArgs[idx] = arg.isHidden();
      }
    }

    int iteration = 0;
    String[] args = substArgs;
    boolean[] hArgs = hiddenArgs;
    RowMetaAndData resultRow = null;
    boolean first = true;
    List<RowMetaAndData> rows = result.getRows();

    if (isDetailed()) {
      logDetailed(
          BaseMessages.getString(
              PKG, "ActionShell.Log.FoundPreviousRows", "" + (rows != null ? rows.size() : 0)));
    }

    while ((first && !execPerRow)
        || (execPerRow && rows != null && iteration < rows.size() && result.getNrErrors() == 0)) {
      first = false;
      if (rows != null && execPerRow) {
        resultRow = rows.get(iteration);
      } else {
        resultRow = null;
      }

      List<RowMetaAndData> cmdRows = null;

      if (execPerRow) {
        // Execute for each input row

        if (argFromPrevious) {
          // Copy the input row to the (command line) arguments

          if (resultRow != null) {
            args = new String[resultRow.size()];
            hArgs = new boolean[resultRow.size()];
            for (int i = 0; i < resultRow.size(); i++) {
              args[i] = resultRow.getString(i, null);
            }
          }
        } else {
          // Just pass a single row
          List<RowMetaAndData> newList = new ArrayList<>();
          newList.add(resultRow);
          cmdRows = newList;
        }
      } else {
        if (argFromPrevious) {
          // Only put the first Row on the arguments
          args = null;
          hArgs = null;
          if (resultRow != null) {
            args = new String[resultRow.size()];
            hArgs = new boolean[resultRow.size()];
            for (int i = 0; i < resultRow.size(); i++) {
              args[i] = resultRow.getString(i, null);
            }
          } else {
            cmdRows = rows;
          }
        } else {
          // Keep it as it was...
          cmdRows = rows;
        }
      }

      executeShell(result, cmdRows, args, hArgs);

      iteration++;
    }

    if (setLogfile && loggingEventListener != null) {
      HopLogStore.getAppender().removeLoggingEventListener(loggingEventListener);
      loggingEventListener.close();

      ResultFile resultFile =
          new ResultFile(
              ResultFile.FILE_TYPE_LOG,
              loggingEventListener.getFile(),
              parentWorkflow.getWorkflowName(),
              getName());
      result.getResultFiles().put(resultFile.getFile().toString(), resultFile);
    }

    return result;
  }

  private void executeShell(
      Result result, List<RowMetaAndData> cmdRows, String[] args, boolean[] hiddenArgs) {
    FileObject fileObject = null;
    String realScript = null;
    FileObject tempFile = null;

    try {
      // What's the exact command?
      String[] base = null;
      List<String> cmds = new ArrayList<>();

      if (isBasic()) {
        logBasic(BaseMessages.getString(PKG, "ActionShell.RunningOn", Const.getSystemOs()));
      }

      if (insertScript) {
        realScript = resolve(script);
      } else {
        String realFilename = resolve(getFilename());
        fileObject = HopVfs.getFileObject(realFilename);
      }

      if (Const.getSystemOs().equals(CONST_WINDOWS_95)) {
        base = new String[] {"command.com", "/C"};
        if (insertScript) {
          tempFile =
              HopVfs.createTempFile("hop", "shell.bat", System.getProperty(CONST_JAVA_IO_TMPDIR));
          fileObject = createTemporaryShellFile(tempFile, realScript);
        }
      } else if (Const.getSystemOs().startsWith(CONST_WINDOWS)) {
        base = new String[] {"cmd.exe", "/C"};
        if (insertScript) {
          tempFile =
              HopVfs.createTempFile("hop", "shell.bat", System.getProperty(CONST_JAVA_IO_TMPDIR));
          fileObject = createTemporaryShellFile(tempFile, realScript);
        }
      } else {
        if (insertScript) {
          tempFile =
              HopVfs.createTempFile("hop", "shell", System.getProperty(CONST_JAVA_IO_TMPDIR));
          fileObject = createTemporaryShellFile(tempFile, realScript);
        }
        base = new String[] {HopVfs.getFilename(fileObject)};
      }

      // Construct the arguments...
      if (argFromPrevious && cmdRows != null) {
        // Add the base command...
        for (String s : base) {
          cmds.add(s);
        }

        if (Const.getSystemOs().equals(CONST_WINDOWS_95)
            || Const.getSystemOs().startsWith(CONST_WINDOWS)) {
          // for windows all arguments including the command itself
          // need to be
          // included in 1 argument to cmd/command.

          StringBuilder cmdline = new StringBuilder(300);

          cmdline.append('"');
          cmdline.append(Const.optionallyQuoteStringByOS(HopVfs.getFilename(fileObject)));
          // Add the arguments from previous results...
          for (RowMetaAndData r : cmdRows) {
            // Normally just one row, but once in a while to remain compatible we have multiple.

            for (int j = 0; j < r.size(); j++) {
              cmdline.append(' ');
              cmdline.append(Const.optionallyQuoteStringByOS(r.getString(j, null)));
            }
          }
          cmdline.append('"');
          cmds.add(cmdline.toString());
        } else {
          // Add the arguments from previous results...
          for (RowMetaAndData r : cmdRows) {
            // Normally just one row, but once in a while to remain compatible we have multiple.

            for (int j = 0; j < r.size(); j++) {
              cmds.add(Const.optionallyQuoteStringByOS(r.getString(j, null)));
            }
          }
        }
      } else if (args != null) {
        // Add the base command...
        for (String s : base) {
          cmds.add(s);
        }

        if (Const.getSystemOs().equals(CONST_WINDOWS_95)
            || Const.getSystemOs().startsWith(CONST_WINDOWS)) {
          // for windows all arguments including the command itself
          // need to be
          // included in 1 argument to cmd/command.

          StringBuilder cmdline = new StringBuilder(300);

          cmdline.append('"');
          cmdline.append(Const.optionallyQuoteStringByOS(HopVfs.getFilename(fileObject)));

          for (String arg : args) {
            cmdline.append(' ');
            cmdline.append(Const.optionallyQuoteStringByOS(arg));
          }
          cmdline.append('"');
          cmds.add(cmdline.toString());
        } else {
          for (String arg : args) {
            cmds.add(arg);
          }
        }
      }

      String logCommand = buildLogCommand(cmds, fileObject, args, hiddenArgs);
      if (isBasic()) {
        logBasic(BaseMessages.getString(PKG, "ActionShell.ExecCommand", logCommand));
      }

      // Build the environment variable list...
      ProcessBuilder procBuilder = new ProcessBuilder(cmds);
      Map<String, String> env = procBuilder.environment();
      String[] variables = getVariableNames();
      for (String variable : variables) {
        if (StringUtils.isNotEmpty(variable)) {
          env.put(variable, Const.NVL(getVariable(variable), ""));
        }
      }

      if (getWorkDirectory() != null && !Utils.isEmpty(Const.rtrim(getWorkDirectory()))) {
        String vfsFilename = resolve(getWorkDirectory());
        File file = new File(HopVfs.getFilename(HopVfs.getFileObject(vfsFilename)));
        procBuilder.directory(file);
      }
      Process proc = procBuilder.start();

      // any error message?
      StreamLogger errorLogger =
          new StreamLogger(getLogChannel(), proc.getErrorStream(), "(stderr)", true);

      // any output?
      StreamLogger outputLogger =
          new StreamLogger(getLogChannel(), proc.getInputStream(), "(stdout)");

      // kick them off
      Thread errorLoggerThread = new Thread(errorLogger);
      errorLoggerThread.start();
      Thread outputLoggerThread = new Thread(outputLogger);
      outputLoggerThread.start();

      proc.waitFor();
      if (isDetailed()) {
        logDetailed(BaseMessages.getString(PKG, "ActionShell.CommandFinished", logCommand));
      }

      // What's the exit status?
      result.setExitStatus(proc.exitValue());
      if (result.getExitStatus() != 0) {
        if (isDetailed()) {
          logDetailed(
              BaseMessages.getString(
                  PKG,
                  "ActionShell.ExitStatus",
                  resolve(getFilename()),
                  "" + result.getExitStatus()));
        }

        result.setNrErrors(1);
      }

      // wait until loggers read all data from stdout and stderr
      errorLoggerThread.join();
      outputLoggerThread.join();

      // close the streams
      // otherwise you get "Too many open files, java.io.IOException" after a lot of iterations
      proc.getErrorStream().close();
      proc.getOutputStream().close();

      // Execution attributes
      if (proc != null) {
        java.util.Map<String, Object> attrs = new java.util.LinkedHashMap<>();
        attrs.put("hop.action.shell.last_exit_code", (long) result.getExitStatus());
        ExecutionAttributes.merge(this, attrs);
      }

    } catch (IOException ioe) {
      logError(
          BaseMessages.getString(
              PKG, "ActionShell.ErrorRunningShell", resolve(getFilename()), ioe.toString()),
          ioe);
      result.setNrErrors(1);
    } catch (InterruptedException ie) {
      Thread.currentThread().interrupt();
      logError(
          BaseMessages.getString(
              PKG, "ActionShell.Shellinterupted", resolve(getFilename()), ie.toString()),
          ie);
      result.setNrErrors(1);
    } catch (Exception e) {
      logError(
          BaseMessages.getString(
              PKG, "ActionShell.UnexpectedError", resolve(getFilename()), e.toString()),
          e);
      result.setNrErrors(1);
    } finally {
      // If we created a temporary file, remove it...
      //
      if (tempFile != null) {
        try {
          tempFile.delete();
        } catch (Exception e) {
          BaseMessages.getString(
              PKG, "ActionShell.UnexpectedError", tempFile.toString(), e.toString());
        }
      }
    }

    if (result.getNrErrors() > 0) {
      result.setResult(false);
    } else {
      result.setResult(true);
    }
  }

  private FileObject createTemporaryShellFile(FileObject tempFile, String fileContent)
      throws Exception {
    // Create a unique new temporary filename in the working directory, put the script in there
    // Set the permissions to execute and then run it...
    //
    if (tempFile != null && fileContent != null) {
      try {
        // flag indicates if current OS is Windows or not
        boolean isWindows = Const.isWindows();
        if (!isWindows) {
          fileContent = replaceWinEOL(fileContent);
        }
        tempFile.createFile();
        OutputStream outputStream = tempFile.getContent().getOutputStream();
        outputStream.write(fileContent.getBytes());
        outputStream.close();
        if (!isWindows) {
          String tempFilename = HopVfs.getFilename(tempFile);
          // Now we have to make this file executable...
          // On Unix-like systems this is done using the command "/bin/chmod +x filename"
          //
          // Safe: the shell action runs commands from the operator's own PATH by design
          @SuppressWarnings("java:S4036")
          ProcessBuilder procBuilder = new ProcessBuilder("chmod", "+x", tempFilename);
          Process proc = procBuilder.start();
          // Eat/log stderr/stdout all messages in a different thread...
          StreamLogger errorLogger =
              new StreamLogger(getLogChannel(), proc.getErrorStream(), toString() + " (stderr)");
          StreamLogger outputLogger =
              new StreamLogger(getLogChannel(), proc.getInputStream(), toString() + " (stdout)");
          new Thread(errorLogger).start();
          new Thread(outputLogger).start();
          proc.waitFor();
        }

      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new Exception("Unable to create temporary file to execute script", e);
      } catch (Exception e) {
        throw new Exception("Unable to create temporary file to execute script", e);
      }
    }
    return tempFile;
  }

  @VisibleForTesting
  String replaceWinEOL(String input) {
    String result = input;
    // replace Windows's EOL if it's contained
    result = result.replaceAll("\\r\\n?", "\n");

    return result;
  }

  @Override
  public boolean isEvaluation() {
    return true;
  }

  @Override
  public boolean isUnconditional() {
    return true;
  }

  @Override
  public List<ResourceReference> getResourceDependencies(
      IVariables variables, WorkflowMeta workflowMeta) {
    List<ResourceReference> references = super.getResourceDependencies(variables, workflowMeta);
    if (!Utils.isEmpty(filename)) {
      String realFileName = resolve(filename);
      ResourceReference reference = new ResourceReference(this);
      reference.getEntries().add(new ResourceEntry(realFileName, ResourceType.FILE));
      references.add(reference);
    }
    return references;
  }

  @Override
  public void check(
      List<ICheckResult> remarks,
      WorkflowMeta workflowMeta,
      IVariables variables,
      IHopMetadataProvider metadataProvider) {
    ValidatorContext ctx = new ValidatorContext();
    AbstractFileValidator.putVariableSpace(ctx, getVariables());
    AndValidator.putValidators(
        ctx, ActionValidatorUtils.notBlankValidator(), ActionValidatorUtils.fileExistsValidator());

    ActionValidatorUtils.andValidator().validate(this, "workDirectory", remarks, ctx);
    // The script is either typed on the Script tab or read from a file.
    if (insertScript) {
      if (StringUtils.isBlank(script)) {
        remarks.add(
            new CheckResult(
                ICheckResult.TYPE_RESULT_ERROR,
                BaseMessages.getString(PKG, "ActionShell.NoScriptSpecified"),
                this));
      }
    } else {
      ActionValidatorUtils.andValidator()
          .validate(
              this,
              "filename",
              remarks,
              AndValidator.putValidators(ActionValidatorUtils.notBlankValidator()));
    }

    if (setLogfile) {
      ActionValidatorUtils.andValidator()
          .validate(
              this,
              "logfile",
              remarks,
              AndValidator.putValidators(ActionValidatorUtils.notBlankValidator()));
    }
  }

  @Override
  public String[] getReferencedObjectDescriptions() {
    if (insertScript) {
      return null;
    }
    return new String[] {
      BaseMessages.getString(PKG, "ActionShell.ReferencedObject.Description"),
    };
  }

  @Override
  public boolean[] isReferencedObjectEnabled() {
    if (insertScript) {
      return null;
    }
    return new boolean[] {!Utils.isEmpty(filename)};
  }

  @Override
  public IHasFilename loadReferencedObject(
      int index, IHopMetadataProvider metadataProvider, IVariables variables) throws HopException {
    if (index != 0 || insertScript || Utils.isEmpty(filename)) {
      throw new HopException(BaseMessages.getString(PKG, "ActionShell.NoScriptFileSpecified"));
    }
    return () -> filename;
  }

  @VisibleForTesting
  protected String buildLogCommand(
      List<String> cmds, FileObject fileObject, String[] args, boolean[] hiddenArgs) {
    if (args == null || hiddenArgs == null || !hasHiddenArgs(hiddenArgs)) {
      return String.join(" ", cmds);
    }
    StringBuilder sb = new StringBuilder();
    boolean isWindows =
        Const.getSystemOs().equals(CONST_WINDOWS_95)
            || Const.getSystemOs().startsWith(CONST_WINDOWS);
    if (isWindows) {
      if (Const.getSystemOs().equals(CONST_WINDOWS_95)) {
        sb.append("command.com /C \"");
      } else {
        sb.append("cmd.exe /C \"");
      }
      sb.append(Const.optionallyQuoteStringByOS(HopVfs.getFilename(fileObject)));
      for (int i = 0; i < args.length; i++) {
        sb.append(' ');
        if (i < hiddenArgs.length && hiddenArgs[i]) {
          sb.append("***");
        } else {
          sb.append(Const.optionallyQuoteStringByOS(args[i]));
        }
      }
      sb.append('"');
    } else {
      sb.append(HopVfs.getFilename(fileObject));
      for (int i = 0; i < args.length; i++) {
        sb.append(' ');
        if (i < hiddenArgs.length && hiddenArgs[i]) {
          sb.append("***");
        } else {
          sb.append(args[i]);
        }
      }
    }
    return sb.toString();
  }

  private boolean hasHiddenArgs(boolean[] hiddenArgs) {
    if (hiddenArgs != null) {
      for (boolean b : hiddenArgs) {
        if (b) {
          return true;
        }
      }
    }
    return false;
  }
}
