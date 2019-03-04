# Spark Context

This document is created to explain myself the understandings of spark internals. Here we refers to the spark team.

## Variables
```scala
// The call site where this SparkContext was constructed.
private val creationSite: CallSite = Utils.getCallSite()

// If true, log warnings instead of throwing exceptions when multiple SparkContexts are active
private val allowMultipleContexts: Boolean =
    config.getBoolean("spark.driver.allowMultipleContexts", false)

val startTime = System.currentTimeMillis()
private[spark] val stopped: AtomicBoolean = new AtomicBoolean(false)

/* ------------------------------------------------------------------------------------- *
| Private variables. These variables keep the internal state of the context, and are    |
| not accessible by the outside world. They're mutable since we want to initialize all  |
| of them to some neutral value ahead of time, so that calling "stop()" while the       |
| constructor is still running is safe.                                                 |
* ------------------------------------------------------------------------------------- */

private var _conf: SparkConf = _
private var _eventLogDir: Option[URI] = None
private var _eventLogCodec: Option[String] = None
private var _listenerBus: LiveListenerBus = _
private var _env: SparkEnv = _
private var _statusTracker: SparkStatusTracker = _
private var _progressBar: Option[ConsoleProgressBar] = None
private var _ui: Option[SparkUI] = None
private var _hadoopConfiguration: Configuration = _
private var _executorMemory: Int = _
private var _schedulerBackend: SchedulerBackend = _
private var _taskScheduler: TaskScheduler = _
private var _heartbeatReceiver: RpcEndpointRef = _
@volatile private var _dagScheduler: DAGScheduler = _
private var _applicationId: String = _
private var _applicationAttemptId: Option[String] = None
private var _eventLogger: Option[EventLoggingListener] = None
private var _executorAllocationManager: Option[ExecutorAllocationManager] = None
private var _cleaner: Option[ContextCleaner] = None
private var _listenerBusStarted: Boolean = false
private var _jars: Seq[String] = _
private var _files: Seq[String] = _
private var _shutdownHookRef: AnyRef = _
private var _statusStore: AppStatusStore = _

```
## Intialisation

The initialisation code resides in a try catch block.

It clones the SparkConf passed to create the SparkContext and validates settings in SparkConf. It checks if the settings has `spark.master` and `spark.app.name` in it. If the `master` is yarn and `deployMode` is cluster, it checks if the configuration contains `spark.yarn.app.id`. Then it logs the app id.

The it set Spark driver host(`spark.driver.host`) and port(`spark.driver.port`) system properties. This explicitly sets the configuration instead of relying on the default value of the config constant.
The default value is Fully Qualified Domain Name(FQDN) of the localhost.

Then it sets `spark.executor.id` to `driver`
Updates the `_jars` variable from `spark.jars` configuration and `_files` from `spark.files`.

if logging is enabled it sets the logging directory from `spark.eventLog.dir` if specified else it will be `/tmp/spark-events`

Next if check if there initialise eventLogCodec with/without compression (`spark.eventLog.compress`, default = `false`)

Next initialise the `_listenerBus` with `LiveListenerBus(_conf)` 

Initialise the app status store and listener before SparkEnv is created so that it gets all events.
```scala
_statusStore = AppStatusStore.createLiveStore(conf)
listenerBus.addToStatusQueue(_statusStore.listener.get)
```

After that Create the Spark execution environment (cache, map output tracker, etc)
```scala
SparkEnv.createDriverEnv(conf, isLocal, listenerBus, SparkContext.numDriverCores(master, conf))
...
SparkEnv.set(_env)
```
If running the REPL, register the repl's output dir(`spark.repl.class.outputDir`) with the file server.

Initialises the `_statusTracker`, `_progressBar`, `_ui`(after checking `spark.ui.enabled` is set).

Bind the UI before starting the task scheduler to communicate the bound port to the cluster manager properly

Initialises the `_hadoopConfiguration`

Adds each JAR dependency for all tasks to be executed on this `SparkContext` in the future. If a jar is added during execution, it will not be available until the next TaskSet starts. It uses `NettyStreamManager` to add those Jars.
```scala env.rpcEnv.fileServer.addJar(file) ```

Same process will happen for files as well after the above.

Then `_executorMemory` will be set from either `spark.executor.memory` 
or 
```scala
System.getenv("SPARK_EXECUTOR_MEMORY") 
``` 
or
```scala 
System.getenv("SPARK_MEM")
``` 
or 1024 MB

We need to register "HeartbeatReceiver" before "createTaskScheduler" because Executor will retrieve "HeartbeatReceiver" in the constructor. (SPARK-6640)

Now we will create the `TaskScheduler` and thereafter the `DAGScheduler`. Then the `TaskScheduler` is started. After that we will update the `_applicationId` from `_taskScheduler.applicationId()`. Set the `applicationId` in `_ui` and `_env,blockManager`

The metrics system for Driver need to be set spark.app.id to app ID. So it should start after we get app ID from the task scheduler and set spark.app.id. Attach the driver metrics servlet handler to the web ui after the metrics system is started.

Initialise `_eventLogger` and then initialise `_executorAllocationManager` to optionally scale number of executors dynamically based on workload

Now some all the variables initialised will start with registering hooks.
```scala
setupAndStartListenerBus()
postEnvironmentUpdate()
postApplicationStart()

// Post init
_taskScheduler.postStartHook()
_env.metricsSystem.registerSource(_dagScheduler.metricsSource)
_env.metricsSystem.registerSource(new BlockManagerSource(_env.blockManager))
_executorAllocationManager.foreach { e =>
  _env.metricsSystem.registerSource(e.executorAllocationManagerSource)
}
```

Make sure the context is stopped if the user forgets about it. This avoids leaving unfinished event logs around after the JVM exits cleanly. It doesn't help if the JVM is killed, though.

