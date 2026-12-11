package strider

import strider.step.*

import fabric.{Arr, Json, Null, Obj, Str, num, str}
import fabric.rw._
import lightdb.store.Collection
import reactify.{Channel, Val, Var}
import lightdb.Sort
import lightdb.filter.FilterExtras
import lightdb.time.Timestamp
import lightdb.id.Id
import lightdb.progress.{Progress, ProgressManager}
import lightdb.transaction.Transaction
import lightdb.trigger.StoreTrigger
import spice.UserException
import rapid.{Fiber, FiberOps, Task, logger, RapidApp}

import java.util.concurrent.{ConcurrentHashMap, Semaphore}
import scala.annotation.tailrec
import scala.jdk.CollectionConverters.*
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.duration.{DurationInt, DurationLong, FiniteDuration}
import scala.math.Ordered.orderingToOrdered

abstract class AbstractWorkflowManager[Parent <: WorkflowParent, WorkflowModel <: AbstractWorkflowModel](
    val collection: Collection[Workflow, WorkflowModel],
    maxConcurrentWorkflows: Int = 1,
    /** How a workflow that states no [[ConcurrencyMode]] of its own treats another of the same name already running. */
    defaultConcurrency: ConcurrencyMode = ConcurrencyMode.Fail,
    /** The most top-level job steps that may hold each named resource at once (see [[strider.step.Step.resources]]). A
      * resource with no entry is unlimited. */
    resourceLimits: Map[String, Int] = Map.empty
) {
  @volatile private var keepAlive = true
  @volatile private var monitorFiber: Fiber[Unit] = _

  val paused: Var[Boolean] = Var(false)

  private val changed = Var(true)
  private val activeCount = new AtomicInteger(0)

  /** Workflows a fork is currently executing. `runningId` is briefly cleared to None between steps
    * (see recurseWorkflow's step completion), so the `runningId === None` selection filter alone
    * would re-pick a still-executing workflow in that window and run it a second time (duplicating
    * `completed`). Membership here excludes it from re-selection until its fork finishes. */
  private val executing = java.util.concurrent.ConcurrentHashMap.newKeySet[Id[Workflow]]()

  /** The name of each workflow a fork is executing, which is what [[ConcurrencyMode]] collides on. */
  private val executingNames = new ConcurrentHashMap[Id[Workflow], String]()

  /** A [[Recycle]] copy, keyed to the run it continues. The copy is inserted while that run is still finishing, and
    * waits for it rather than colliding with it. */
  private val continuations = new ConcurrentHashMap[Id[Workflow], Id[Workflow]]()

  /** Running workflows already cancelled to make way for a [[ConcurrencyMode.CancelAndRestart]] workflow. */
  private val cancelling = java.util.concurrent.ConcurrentHashMap.newKeySet[Id[Workflow]]()

  private val resourceSemaphores: Map[String, Semaphore] =
    resourceLimits.collect { case (resource, limit) if limit > 0 => resource -> new Semaphore(limit, true) }

  /** How many due workflows one selection looks past a workflow it cannot start yet. */
  private val CandidateLimit = 100

  /** Per-workflow pause signal updated by [[pause]] / [[unpause]] and read
    * by [[StatefulJobContext.checkpoint]] in the running step's hot loop.
    * Registered when a job starts executing, removed when it ends.
    * AtomicBoolean so concurrent checkpoint calls from a parallel stream
    * can compare-and-set: only the first observer wins the durable write. */
  private val pauseRefs: ConcurrentHashMap[Id[Workflow], AtomicBoolean] = new ConcurrentHashMap()

  /** Resolve the WorkflowParent (template) for a given sourceId. Override to provide storage lookup. */
  protected def resolveParent(sourceId: Id[WorkflowParent]): Task[Option[Parent]]

  /** Called when a workflow first transitions from scheduled to running.
    * Sigil/Strider downstream consumers fold this into their event log
    * so the run's start is visible alongside its later step / completion
    * events. Default no-op. */
  protected def onWorkflowStarted(workflow: Workflow): Task[Unit] = Task.unit

  /** Called when a workflow completes successfully. Override to add custom behavior. */
  protected def onWorkflowCompleted(workflow: Workflow): Task[Unit] = Task.unit

  /** Called when a workflow fails. Override to add custom behavior. */
  protected def onWorkflowFailed(workflow: Workflow): Task[Unit] = Task.unit

  /** Called when a workflow is cancelled, before the cancel waits for a step it has running. An app ends that step's
    * outside work here (a call it waits on), so the step ends now; a step that fails while its workflow is being
    * cancelled is recorded as cancelled, neither retried nor continued past. Default no-op. */
  protected def onCancelRequested(workflowId: Id[Workflow]): Task[Unit] = Task.unit

  private val cancelRequests = java.util.concurrent.ConcurrentHashMap.newKeySet[Id[Workflow]]()

  /** Called when a step is about to execute. Override to add custom
    * behavior — Sigil uses this to surface a "step started" Event in
    * the originating conversation. Default no-op. */
  protected def onStepStarted(workflow: Workflow, stepId: Id[Step]): Task[Unit] = Task.unit

  /** Called when a step completes (success or failure). Override to add custom behavior. */
  protected def onStepCompleted(workflow: Workflow, stepId: Id[Step], success: Boolean): Task[Unit] = Task.unit

  def init(): Task[Unit] = for {
    _ <- logger.info("Initializing Workflow Manager...")
    _ = keepAlive = true
    _ = activeCount.set(0)
    _ = executing.clear()
    _ = executingNames.clear()
    _ = continuations.clear()
    _ = cancelling.clear()
    _ = collection.trigger += new StoreTrigger[Workflow, WorkflowModel] {
      override def insert(doc: Workflow, transaction: Transaction[Workflow, WorkflowModel]): Task[Unit] = Task(changed @= true)
      override def upsert(doc: Workflow, transaction: Transaction[Workflow, WorkflowModel]): Task[Unit] = Task(changed @= true)
    }
    _ <- collection.transaction { txn =>
      txn.stream
        .filter(w => w.runningId.isDefined || w.waitingStepId.isDefined || w.pausedStepId.isDefined)
        .foreach { w =>
          scribe.info(s"Recovering workflow: ${w.name} (created: ${w.created}, runningId: ${w.runningId}, waitingStepId: ${w.waitingStepId}, pausedStepId: ${w.pausedStepId})")
        }
        .evalMap { workflow =>
          if (workflow.pausedStepId.isDefined) {
            // Already paused; clean up any stale runningId from a crash that
            // happened between StatefulJobContext.checkpoint persisting and
            // executeJob's JobPausedException handler re-queueing the step.
            scribe.info(s"Restoring paused workflow: ${workflow.name}")
            modify(workflow._id, txn) { workflow =>
              val needsRequeue = workflow.runningId.exists(id => !workflow.queue.contains(id))
              val newQueue = workflow.runningId match {
                case Some(id) if needsRequeue => id :: workflow.queue
                case _ => workflow.queue
              }
              Task.pure(workflow.copy(
                runningId = None,
                queue = newQueue,
                pauseRequested = false
              ))
            }
          } else if (workflow.runningId.isDefined) {
            scribe.info(s"Failing crashed workflow: ${workflow.name}")
            modify(workflow._id, txn) { workflow =>
              val stepFailure = workflow.runningId match {
                case Some(stepId) => List(WorkflowHistory(WorkflowActivity.StepFailure(stepId, "Server stopped while step running")))
                case None => Nil
              }
              val completed = workflow.runningId match {
                case Some(stepId) => stepId :: workflow.completed
                case None => workflow.completed
              }
              val workflowCompleted = WorkflowHistory(WorkflowActivity.Completed(false))
              Task.pure(workflow.copy(
                runningId = None,
                completed = completed,
                history = workflowCompleted :: stepFailure ::: workflow.history
              ))
            }
          } else {
            // Workflow was waiting on a trigger/approval — clean up and fail
            scribe.info(s"Failing waiting workflow after restart: ${workflow.name}")
            unregisterIfTrigger(workflow, workflow.waitingStepId.get).flatMap { _ =>
              modify(workflow._id, txn) { workflow =>
                Task.pure(workflow.copy(
                  waitingStepId = None,
                  waitingSince = None,
                  history =
                    WorkflowHistory(WorkflowActivity.Completed(false)) ::
                      WorkflowHistory(WorkflowActivity.StepFailure(
                        workflow.waitingStepId.get,
                        "Server stopped while waiting"
                      )) :: workflow.history
                ))
              }
            }
          }
        }
        .drain
    }
    _ <- collection.reIndex()
    fiber = monitor(0L).start()
  } yield {
    monitorFiber = fiber
  }

  private def monitor(nextCheck: Long): Task[Unit] = if (!keepAlive) {
    Task.unit
  } else if ((changed() || System.currentTimeMillis() >= nextCheck) && !paused()) {
    for {
      _ <- checkWaitingWorkflows()
      next <- runNextScheduled()
      _ <- monitor(next)
    } yield ()
  } else {
    Task.sleep(500.millis).flatMap(_ => monitor(nextCheck))
  }

  private def checkWaitingWorkflows(): Task[Unit] = collection.transaction { txn =>
    txn.query
      .filter(w => w.finished === false)
      .stream
      .filter(_.waitingStepId.isDefined)
      .evalMap { workflow =>
        val stepId = workflow.waitingStepId.get
        workflow.byStepId(stepId) match {
          case Some(trigger: Trigger) =>
            trigger.check(workflow).flatMap {
              case Some(payload) =>
                resumeFromWait(workflow, stepId, payload, txn)
              case None =>
                checkStepTimeout(workflow, stepId, trigger.timeoutMs, trigger.timeoutAction, txn)
            }
          case Some(approval: Approval) =>
            checkStepTimeout(workflow, stepId, approval.timeoutMs, approval.timeoutAction, txn)
          case _ => Task.unit
        }
      }
      .drain
  }

  private def checkStepTimeout(workflow: Workflow,
                                stepId: Id[Step],
                                timeoutMs: Option[Long],
                                timeoutAction: TimeoutAction,
                                txn: Transaction[Workflow, WorkflowModel]): Task[Unit] = {
    (timeoutMs, workflow.waitingSince) match {
      case (Some(timeout), Some(since)) if System.currentTimeMillis() - since >= timeout =>
        handleTimeout(workflow, stepId, timeoutAction, txn).map(_ => ())
      case _ => Task.unit
    }
  }

  private def handleTimeout(workflow: Workflow,
                             stepId: Id[Step],
                             action: TimeoutAction,
                             txn: Transaction[Workflow, WorkflowModel]): Task[Workflow] = {
    // Unregister trigger if applicable
    unregisterIfTrigger(workflow, stepId).flatMap { _ =>
      action match {
        case TimeoutAction.Proceed =>
          addHistory(workflow._id, WorkflowActivity.TimedOut(Some(stepId)), txn).flatMap { w =>
            modify(w._id, txn) { wf =>
              Task.pure(wf.copy(
                waitingStepId = None,
                waitingSince = None,
                completed = stepId :: wf.completed,
                payloads = wf.payloads + (stepId -> Null)
              ))
            }
          }.flatMap { wf =>
            changed @= true
            Task.pure(wf)
          }
        case TimeoutAction.Skip =>
          addHistory(workflow._id, WorkflowActivity.TimedOut(Some(stepId)), txn).flatMap { w =>
            modify(w._id, txn) { wf =>
              Task.pure(wf.copy(
                waitingStepId = None,
                waitingSince = None
              ))
            }
          }.flatMap { wf =>
            changed @= true
            Task.pure(wf)
          }
        case TimeoutAction.Fail =>
          modify(workflow._id, txn) { wf =>
            Task.pure(wf.copy(
              waitingStepId = None,
              waitingSince = None,
              history =
                WorkflowHistory(WorkflowActivity.Completed(false)) ::
                  WorkflowHistory(WorkflowActivity.TimedOut(Some(stepId))) :: wf.history
            ))
          }
      }
    }
  }

  private def resumeFromWait(workflow: Workflow,
                              stepId: Id[Step],
                              payload: Json,
                              txn: Transaction[Workflow, WorkflowModel]): Task[Unit] = {
    workflow.byStepId(stepId) match {
      case Some(trigger: Trigger) if trigger.mode == TriggerMode.Branch =>
        branchFromTrigger(workflow, trigger, payload, txn)
      case _ =>
        continueFromWait(workflow, stepId, payload, txn)
    }
  }

  private def continueFromWait(workflow: Workflow,
                                stepId: Id[Step],
                                payload: Json,
                                txn: Transaction[Workflow, WorkflowModel]): Task[Unit] = {
    unregisterIfTrigger(workflow, stepId).flatMap { _ =>
      // Once its wait is cleared the workflow looks idle and due until its next step is recorded as running, so it is
      // marked as executing first: the monitor would otherwise start it a second time.
      whileExecuting(workflow._id)(for {
        _ <- addHistory(workflow._id, WorkflowActivity.Resumed(stepId, payload), txn)
        wf <- modify(workflow._id, txn) { wf =>
          Task.pure(wf.copy(
            waitingStepId = None,
            waitingSince = None,
            completed = stepId :: wf.completed,
            payloads = wf.payloads + (stepId -> payload)
          ))
        }
        _ = changed @= true
        _ <- executeWorkflow(wf, txn)
      } yield ())
    }
  }

  /** Runs `task` with the workflow marked as executing, after any run of it that is still ending. */
  private def whileExecuting(workflowId: Id[Workflow], attempts: Int = 200)(task: => Task[Unit]): Task[Unit] = Task.defer {
    if (executing.add(workflowId)) task.guarantee(Task { executing.remove(workflowId); () })
    else if (attempts == 0) task
    else Task.sleep(25.millis).flatMap(_ => whileExecuting(workflowId, attempts - 1)(task))
  }

  private def branchFromTrigger(workflow: Workflow,
                                 trigger: Trigger,
                                 payload: Json,
                                 txn: Transaction[Workflow, WorkflowModel]): Task[Unit] = {
    // Clone the workflow at its current state — the clone continues, the original stays parked
    val clone = workflow.copy(
      waitingStepId = None,
      waitingSince = None,
      completed = trigger.id :: workflow.completed,
      payloads = workflow.payloads + (trigger.id -> payload),
      parentRunId = Some(workflow._id),
      history = WorkflowHistory(WorkflowActivity.Resumed(trigger.id, payload)) :: workflow.history,
      _id = Id()
    )
    for {
      inserted <- collection.transaction(_.insert(clone))
      _ = changed @= true
    } yield ()
  }

  /**
   * Resume a workflow that is waiting on a trigger or approval.
   */
  def resume(workflowId: Id[Workflow], stepId: Id[Step], payload: Json): Task[Workflow] = {
    collection.transaction { txn =>
      txn.get(workflowId).flatMap {
        case Some(workflow) if workflow.waitingStepId.contains(stepId) =>
          resumeFromWait(workflow, stepId, payload, txn).flatMap(_ => txn.get(workflowId).map(_.get))
        case Some(_) =>
          Task.error(UserException(s"Workflow $workflowId is not waiting on step $stepId"))
        case None =>
          Task.error(UserException(s"Workflow $workflowId not found"))
      }
    }.flatTap(wf => Task { if (wf.runningId.isEmpty) cancelRequests.remove(workflowId); () })
  }

  /**
   * Cancel a workflow. Unregisters any active triggers and marks the workflow as cancelled.
   */
  def cancel(workflowId: Id[Workflow]): Task[Workflow] = {
    Task { cancelRequests.add(workflowId); () }.flatMap(_ => onCancelRequested(workflowId)).flatMap(_ => collection.transaction { txn =>
      txn.get(workflowId).flatMap {
        case Some(workflow) if !workflow.finished =>
          val unregTask = workflow.waitingStepId.map(sid => unregisterIfTrigger(workflow, sid)).getOrElse(Task.unit)
          unregTask.flatMap { _ =>
            modify(workflow._id, txn) { wf =>
              Task.pure(wf.copy(
                runningId = None,
                waitingStepId = None,
                waitingSince = None,
                history =
                  WorkflowHistory(WorkflowActivity.Completed(false)) ::
                    WorkflowHistory(WorkflowActivity.Cancelled) :: wf.history
              ))
            }
          }
        case Some(workflow) =>
          Task.pure(workflow) // Already finished
        case None =>
          Task.error(UserException(s"Workflow $workflowId not found"))
      }
    }).guarantee(Task { if (!executing.contains(workflowId)) cancelRequests.remove(workflowId); () })
  }

  private enum Selection {
    case Start(workflow: Workflow)
    case Reject(workflow: Workflow, running: List[Id[Workflow]])
    case Wait(until: Long, cancel: List[Id[Workflow]])
  }

  private val selectionLock = new Object

  private case class Picked(next: Either[Long, Workflow],
                            rejected: Option[Workflow] = None,
                            cancel: List[Id[Workflow]] = Nil)

  /** The effective [[ConcurrencyMode]] of a workflow. */
  def concurrencyOf(workflow: Workflow): ConcurrencyMode = workflow.concurrency.getOrElse(defaultConcurrency)

  /** The workflows of the same name a fork is executing now, other than this one. */
  private def runningInstancesOf(workflow: Workflow): List[Id[Workflow]] =
    executingNames.asScala.collect { case (id, name) if name == workflow.name && id != workflow._id => id }.toList

  /**
   * Chooses what the monitor does next from the idle unfinished workflows, in priority then schedule order. A workflow
   * it cannot start yet (already executing, waiting on the run it continues, or waiting for a run it cancelled to stop)
   * is passed over so the workflows behind it still start; the first workflow not yet due ends the search, as it always
   * has.
   */
  private def select(candidates: List[Workflow], now: Long): Selection = {
    @tailrec
    def next(rest: List[Workflow], passedOver: Boolean, cancel: List[Id[Workflow]]): Selection = rest match {
      case Nil =>
        Selection.Wait(now + (if (passedOver) 1_000L else 5_000L), cancel)
      case workflow :: _ if workflow.scheduled > now =>
        Selection.Wait(if (passedOver) math.min(workflow.scheduled, now + 1_000L) else workflow.scheduled, cancel)
      case workflow :: tail if workflow.queue.isEmpty || executing.contains(workflow._id) =>
        next(tail, passedOver = true, cancel)
      case workflow :: tail if workflow.byStepId(workflow.queue.head).exists(step => !resourcesFree(step)) =>
        // Its first step would only wait for a resource, holding a slot another workflow could use.
        next(tail, passedOver = true, cancel)
      case workflow :: tail =>
        val running = runningInstancesOf(workflow)
        val predecessor = Option(continuations.get(workflow._id))
        if (running.isEmpty) Selection.Start(workflow)
        else if (predecessor.exists(running.contains)) next(tail, passedOver = true, cancel)
        else concurrencyOf(workflow) match {
          case ConcurrencyMode.AllowConcurrent => Selection.Start(workflow)
          case ConcurrencyMode.Fail => Selection.Reject(workflow, running)
          case ConcurrencyMode.CancelAndRestart =>
            val toCancel = running.filter(cancelling.add)
            next(tail, passedOver = true, cancel ::: toCancel)
        }
    }
    next(candidates, passedOver = false, Nil)
  }

  private def runNextScheduled(): Task[Long] = {
    // Reset up front (not only on the else path): when the slots are full this must clear too, or
    // `changed` stays true and the monitor tight-loops instead of sleeping, starving the very
    // workflow fibers it just forked. It is set true again only when a workflow is actually started,
    // to force one immediate re-check that fills any remaining slot.
    changed @= false
    if (activeCount.get() >= maxConcurrentWorkflows) {
      Task.pure(System.currentTimeMillis() + 1_000L)
    } else {
      // Select AND claim (persist runningId) the next workflow in one short transaction, then run
      // it in its OWN transaction. A workflow holds its transaction for its whole lifetime
      // (recurseWorkflow), so concurrent workflows cannot share one; and claiming before the fork
      // returns keeps the next selection from re-picking a workflow whose execution has not yet
      // recorded runningId. `Left` = nothing to run now, wait until; `Right` = run this claimed one.
      collection.transaction { txn =>
        txn.query
          .filter { w =>
            w.finished === false && w.runningId === None && w.waitingStepId === None && w.pausedStepId === None
          }
          .sort(
            Sort.ByField(collection.model.priority).desc,
            Sort.ByField(collection.model.scheduled).asc
          )
          .limit(CandidateLimit)
          .stream
          .toList
          .flatMap { candidates =>
            val now = System.currentTimeMillis()
            // Deciding and claiming happen under one lock: two monitor passes (a manager initialized twice, or a
            // fork racing the monitor) must neither claim the same workflow nor both find no running instance
            // of a name and start two.
            val decision = selectionLock.synchronized {
              select(candidates, now) match {
                case start @ Selection.Start(workflow) if executing.add(workflow._id) =>
                  executingNames.put(workflow._id, workflow.name)
                  continuations.remove(workflow._id)
                  start
                case reject @ Selection.Reject(workflow, _) if executing.add(workflow._id) => reject
                case Selection.Start(_) | Selection.Reject(_, _) => Selection.Wait(now + 100L, Nil)
                case wait => wait
              }
            }
            decision match {
              case Selection.Start(workflow) =>
                // Claimed: in-flight (so the inter-step runningId=None window can't re-select it), with
                // runningId persisted. recurseWorkflow re-pops this same head step, so the claim neither
                // skips nor double-runs it.
                modify(workflow._id, txn)(w => Task.pure(w.copy(runningId = Some(w.queue.head))))
                  .map(claimed => Picked(Right(claimed)))
              case Selection.Reject(workflow, running) =>
                val reason = s"${workflow.name} is already running (${running.map(_.value).mkString(", ")})"
                modify(workflow._id, txn) { w =>
                  Task.pure(w.copy(
                    runningId = None,
                    history = WorkflowHistory(WorkflowActivity.Completed(false)) ::
                      WorkflowHistory(WorkflowActivity.StepFailure(w.queue.head, reason)) :: w.history
                  ))
                }.map(rejected => Picked(Left(now), rejected = Some(rejected)))
                  .guarantee(Task(executing.remove(workflow._id)).unit)
              case Selection.Wait(until, cancel) =>
                Task.pure(Picked(Left(until), cancel = cancel))
            }
          }
      }.flatMap {
        case Picked(_, Some(rejected), _) =>
          scribe.warn(s"Not starting ${rejected.name} (${rejected._id.value}): another ${rejected.name} is already running")
          changed @= true
          onWorkflowFailed(rejected).handleError(t => logger.error(s"onWorkflowFailed for rejected ${rejected.name}", t)).map(_ => 0L)
        case Picked(Left(nextTime), _, toCancel) =>
          toCancel.foldLeft(Task.unit) { (task, id) =>
            task.flatMap { _ =>
              scribe.info(s"Cancelling workflow ${id.value} so a newer run of the same workflow can start")
              cancel(id).map(_ => ()).handleError(t => logger.error(s"Failed to cancel ${id.value} for a restart", t))
            }
          }.map(_ => nextTime)
        case Picked(Right(workflow), _, _) =>
          scribe.info(s"Executing ${workflow.name}")
          activeCount.incrementAndGet()
          changed @= true
          val run = collection.transaction { wfTxn =>
            wfTxn.get(workflow._id).flatMap {
              case Some(fresh) if !fresh.finished =>
                executeWorkflow(fresh, wfTxn).handleError { throwable =>
                  scribe.error(s"Workflow ${workflow.name} failed unexpectedly", throwable)
                  // An exception that escapes the per-step failure handling (e.g.
                  // thrown from a Job body running under executeBranch, which has
                  // no per-step handleError) used to leave the row mid-run and
                  // never fire onWorkflowFailed, so lifecycle observers hung on a
                  // stale "running" state with no failure surfaced. Settle the run
                  // as finished+Failure and invoke the failure hook so observers
                  // see a terminal outcome.
                  markFailedUnexpectedly(fresh._id, throwable, wfTxn)
                    .handleError(t => logger.error(s"Failed to settle ${workflow.name} after unexpected failure", t).map(_ => ()))
                    .map(_ => ())
                }
              case _ => Task.unit
            }
          }.guarantee(Task {
            executing.remove(workflow._id)
            executingNames.remove(workflow._id)
            cancelling.remove(workflow._id)
            activeCount.decrementAndGet()
            scribe.info(s"Finished execute for ${workflow.name}")
          })
          // With more than one slot, fork so the monitor loop returns immediately and
          // starts the next scheduled workflow; otherwise await to preserve the single
          // slot's serial semantics.
          if (maxConcurrentWorkflows > 1) run.start.map(_ => 0L) else run.map(_ => 0L)
      }
    }
  }

  def schedule(name: String,
               steps: List[Step],
               sourceId: Id[WorkflowParent],
               timeStamp: Long = System.currentTimeMillis(),
               priority: Double = 1.0,
               variables: Map[String, Json] = Map.empty,
               variableDefs: List[WorkflowVariable] = Nil,
               tags: Set[String] = Set.empty,
               workflowTimeoutMs: Option[Long] = None,
               conversationId: Option[String] = None,
               concurrency: Option[ConcurrencyMode] = None): Task[Workflow] = {
    val workflow = Workflow(
      name = name,
      steps = steps,
      scheduled = timeStamp,
      queue = steps.map(_.id),
      sourceId = sourceId,
      variableDefs = variableDefs,
      priority = priority,
      variables = variables,
      tags = tags,
      workflowTimeoutMs = workflowTimeoutMs,
      conversationId = conversationId,
      concurrency = concurrency,
      history = List(
        WorkflowHistory(WorkflowActivity.Scheduled(timeStamp)),
        WorkflowHistory(WorkflowActivity.Created)
      )
    ).withVariableDefaults
    val missing = workflow.validateVariables
    if (missing.nonEmpty) {
      Task.error(UserException(s"Missing required variables: ${missing.mkString(", ")}"))
    } else {
      collection.transaction(_.insert(workflow).flatTap(_ => Task(changed @= true)))
    }
  }

  def scheduleIn(name: String,
                 steps: List[Step],
                 sourceId: Id[WorkflowParent],
                 duration: FiniteDuration,
                 priority: Double = 1.0,
                 variables: Map[String, Json] = Map.empty,
                 variableDefs: List[WorkflowVariable] = Nil,
                 tags: Set[String] = Set.empty,
                 workflowTimeoutMs: Option[Long] = None,
                 concurrency: Option[ConcurrencyMode] = None): Task[Workflow] = schedule(
    name = name,
    steps = steps,
    sourceId = sourceId,
    timeStamp = System.currentTimeMillis() + duration.toMillis,
    priority = priority,
    variables = variables,
    variableDefs = variableDefs,
    tags = tags,
    workflowTimeoutMs = workflowTimeoutMs,
    concurrency = concurrency
  )

  def byId(workflowId: Id[Workflow]): Task[Option[Workflow]] = collection.transaction(_.get(workflowId))

  /**
   * List workflows matching optional filters.
   */
  def list(status: Option[WorkflowStatus] = None,
           tag: Option[String] = None,
           name: Option[String] = None,
           limit: Int = 50): Task[List[Workflow]] = collection.transaction { txn =>
    txn.query
      .sort(Sort.ByField(collection.model.scheduled).desc)
      .stream
      .filter { wf =>
        status.forall(_ == wf.status) &&
        tag.forall(wf.tags.contains) &&
        name.forall(wf.name.contains)
      }
      .take(limit)
      .toList
  }

  /**
   * Check if a workflow with the given name and tags is already active (not finished).
   * Useful for deduplication — call before schedule() to prevent duplicates.
   */
  def existsActive(name: String, tags: Set[String] = Set.empty): Task[Boolean] = collection.transaction { txn =>
    txn.query
      .filter(w => w.finished === false && w.name === name)
      .stream
      .filter(wf => tags.isEmpty || tags.subsetOf(wf.tags))
      .firstOption
      .map(_.isDefined)
  }

  /**
   * Schedule only if no active workflow with the same name exists.
   * Returns None if a duplicate was detected.
   */
  def scheduleIfNotActive(name: String,
                          steps: List[Step],
                          sourceId: Id[WorkflowParent],
                          timeStamp: Long = System.currentTimeMillis(),
                          priority: Double = 1.0,
                          variables: Map[String, Json] = Map.empty,
                          variableDefs: List[WorkflowVariable] = Nil,
                          tags: Set[String] = Set.empty): Task[Option[Workflow]] = {
    existsActive(name, tags).flatMap {
      case true => Task.pure(None)
      case false => schedule(name, steps, sourceId, timeStamp, priority, variables, variableDefs, tags).map(Some(_))
    }
  }

  /**
   * Cancel all active workflows matching the given filters.
   */
  def cancelAll(name: Option[String] = None,
                tag: Option[String] = None): Task[List[Workflow]] = collection.transaction { txn =>
    txn.query
      .filter(_.finished === false)
      .stream
      .filter { wf =>
        name.forall(_ == wf.name) &&
        tag.forall(wf.tags.contains)
      }
      .toList
  }.flatMap { workflows =>
    Task.sequence(workflows.map(wf => cancel(wf._id)))
  }

  def waitForStatus(workflowId: Id[Workflow],
                    status: WorkflowStatus,
                    allowForLaterStatuses: Boolean = true,
                    delay: FiniteDuration = 500.millis): Task[Workflow] = collection.transaction { txn =>
    txn.get(workflowId).flatMap {
      case Some(workflow) => if (workflow.status == status || (allowForLaterStatuses && workflow.status >= status)) {
        Task.pure(workflow)
      } else {
        Task.sleep(delay).flatMap(_ => waitForStatus(workflowId, status, allowForLaterStatuses, delay))
      }
      case None => Task.error(new RuntimeException(s"Workflow not found by id: $workflowId"))
    }
  }

  def waitForFinished(workflowId: Id[Workflow], delay: FiniteDuration = 500.millis): Task[Workflow] = collection.transaction { txn =>
    txn.get(workflowId).flatMap {
      case Some(workflow) => if (workflow.finished) {
        Task.pure(workflow)
      } else {
        Task.sleep(delay).flatMap(_ => waitForFinished(workflowId, delay))
      }
      case None => Task.error(new RuntimeException(s"Workflow not found by id: $workflowId"))
    }
  }

  private def executeWorkflow(workflow: Workflow, txn: Transaction[Workflow, WorkflowModel]): Task[Unit] = if (!workflow.finished) {
    (for {
      started <- if (!workflow.started) addHistory(workflow._id, WorkflowActivity.Starting, txn) else Task.pure(workflow)
      wf <- recurseWorkflow(started, txn)
      _ <- addHistory(workflow._id, WorkflowActivity.Completed(true), txn).when(!wf.finished && wf.waitingStepId.isEmpty && wf.pausedStepId.isEmpty)
      final_ <- txn.get(workflow._id).map(_.get)
      _ <- if (final_.finished && final_.status == WorkflowStatus.Success) onWorkflowCompleted(final_)
           else if (final_.finished && final_.status == WorkflowStatus.Failure && !final_.history.exists(_.activity == WorkflowActivity.Cancelled))
             onWorkflowFailed(final_)
           else Task.unit
    } yield ()).guarantee(Task { cancelRequests.remove(workflow._id); () })
  } else {
    logger.warn(s"${workflow.name} submitted to execute, but is already finished")
  }

  private def recurseWorkflow(workflow: Workflow,
                              txn: Transaction[Workflow, WorkflowModel]): Task[Workflow] = if (workflow.queue.nonEmpty && !workflow.finished && workflow.waitingStepId.isEmpty && workflow.pausedStepId.isEmpty) {
    // Honor a pending pause request at the step boundary. Pause-mid-step
    // (StatefulJob) is handled in executeJob; this branch covers either
    // (a) a plain Job that ran to completion AFTER pause was requested, or
    // (b) a pause request that arrived between steps. Either way, transition
    // to Paused with pausedStepId pointing at the next step in the queue.
    if (workflow.pauseRequested) {
      val nextStepId = workflow.queue.head
      return modify(workflow._id, txn) { wf =>
        Task.pure(wf.copy(
          runningId = None,
          pauseRequested = false,
          pausedStepId = Some(nextStepId),
          history = WorkflowHistory(WorkflowActivity.Paused(Some(nextStepId), Null)) :: wf.history
        ))
      }
    }
    // Check workflow-level timeout
    val timedOut = for {
      timeout <- workflow.workflowTimeoutMs
      startHistory <- workflow.history.find(_.activity == WorkflowActivity.Starting)
    } yield System.currentTimeMillis() - startHistory.created >= timeout

    if (timedOut.contains(true)) {
      return modify(workflow._id, txn) { wf =>
        Task.pure(wf.copy(
          runningId = None,
          history =
            WorkflowHistory(WorkflowActivity.Completed(false)) ::
              WorkflowHistory(WorkflowActivity.TimedOut(None)) :: wf.history
        ))
      }
    }
    val stepId = workflow.queue.head
    val w = workflow.copy(
      queue = workflow.queue.tail,
      runningId = Some(stepId),
      modified = Timestamp()
    )
    txn.upsert(w).flatMap { workflow =>
      val step = workflow.running.getOrElse(throw UserException(s"Unable to find running step ${workflow.runningId} in workflow ${workflow.name}"))
      val startedHook =
        if (workflow.completed.isEmpty) onWorkflowStarted(workflow).handleError(_ => Task.unit)
        else Task.unit
      startedHook.flatMap(_ => onStepStarted(workflow, stepId).handleError(_ => Task.unit)).flatMap { _ =>
        step match {
          case job: Job[?] => executeJob(workflow, job, txn)
          case trigger: Trigger => enterTriggerWait(workflow, trigger, txn)
          case condition: Condition => evaluateCondition(workflow, condition, txn)
          case approval: Approval => enterApprovalWait(workflow, approval, txn)
          case parallel: Parallel => executeParallel(workflow, parallel, txn)
          case loop: Loop => executeLoop(workflow, loop, txn)
          case sub: SubWorkflow => executeSubWorkflow(workflow, sub, txn)
          case _: Recycle => executeRecycle(workflow, txn)
          case _ => Task.error(new UnsupportedOperationException(s"Step type ${step.getClass.getSimpleName} not supported"))
        }
      }
    }
  } else {
    Task.pure(workflow)
  }

  private enum ResourceWait {
    case Held(permits: List[Semaphore])
    case Paused
    case Cancelled
  }

  /** The limited resources a step needs, in a fixed order so two steps needing the same pair cannot deadlock. */
  private def limitedResourcesOf(step: Step): List[(String, Semaphore)] =
    step.resources.toList.sorted.flatMap(r => resourceSemaphores.get(r).map(r -> _))

  /** Whether every limited resource the step needs has a permit free now. */
  private def resourcesFree(step: Step): Boolean = limitedResourcesOf(step).forall(_._2.availablePermits() > 0)

  /** A job step, run once it holds a permit for every limited resource it declares. The permits are held across its
    * retries and released before the workflow moves on to its next step. */
  private def executeJob(workflow: Workflow,
                         job: Job[?],
                         txn: Transaction[Workflow, WorkflowModel]): Task[Workflow] = {
    val limited = limitedResourcesOf(job)
    val run: Task[Workflow] =
      if (limited.isEmpty) runJob(workflow, job, txn)
      else awaitResources(workflow, job, limited).flatMap {
        case ResourceWait.Held(permits) =>
          runJob(workflow, job, txn).guarantee(Task(permits.foreach(_.release())))
        case ResourceWait.Paused =>
          // Paused before it started: park the workflow at this step, as a pause between steps does.
          modify(workflow._id, txn) { wf =>
            Task.pure(wf.copy(
              runningId = None,
              queue = job.id :: wf.queue.filterNot(_ == job.id),
              pauseRequested = false,
              pausedStepId = Some(job.id),
              history = WorkflowHistory(WorkflowActivity.Paused(Some(job.id), Null)) :: wf.history
            ))
          }
        case ResourceWait.Cancelled =>
          txn.get(workflow._id).map(_.getOrElse(workflow))
      }
    run.flatMap(wf => recurseWorkflow(wf, txn))
  }

  /** Waits for a permit on each resource in turn, giving up if the workflow is paused or cancelled meanwhile. */
  private def awaitResources(workflow: Workflow, job: Job[?], limited: List[(String, Semaphore)]): Task[ResourceWait] = {
    val pauseRef = new AtomicBoolean(workflow.pauseRequested)
    pauseRefs.put(workflow._id, pauseRef)
    val total = workflow.steps.map(_.weight).sum
    val current = workflow.completed.flatMap(workflow.byStepId).map(_.weight).sum
    def release(held: List[Semaphore]): Unit = held.foreach(_.release())
    def loop(held: List[Semaphore], rest: List[(String, Semaphore)], announced: Option[String], lastCheck: Long): Task[ResourceWait] = rest match {
      case Nil => Task.pure(ResourceWait.Held(held))
      case (resource, semaphore) :: tail =>
        Task(semaphore.tryAcquire(1, java.util.concurrent.TimeUnit.SECONDS)).flatMap {
          case true => loop(semaphore :: held, tail, announced, lastCheck)
          case false if pauseRef.get() =>
            release(held)
            Task.pure(ResourceWait.Paused)
          case false =>
            if (!announced.contains(resource)) {
              scribe.info(s"${workflow.name}: ${job.name} is waiting for $resource")
              WorkflowProgress @= Some(ProgressUpdate(workflow, job, None, if (total > 0) current / total else 0.0, Some(s"Waiting for $resource")))
            }
            val now = System.currentTimeMillis()
            if (now - lastCheck < 5_000L) loop(held, rest, Some(resource), lastCheck)
            else collection.transaction(_.get(workflow._id)).flatMap {
              case Some(wf) if !wf.finished => loop(held, rest, Some(resource), now)
              case _ =>
                release(held)
                Task.pure(ResourceWait.Cancelled)
            }
        }
    }
    loop(Nil, limited, None, System.currentTimeMillis()).guarantee(Task { pauseRefs.remove(workflow._id, pauseRef); () })
  }

  private def runJob(workflow: Workflow,
                     job: Job[?],
                     txn: Transaction[Workflow, WorkflowModel],
                     attempt: Int = 0): Task[Workflow] = {
    val p = Var(Progress(None))
    val pm = ProgressManager.timeDelayed(5.seconds, ProgressManager(p))
    val total = workflow.steps.map(_.weight).sum
    val current = workflow.completed.flatMap(workflow.byStepId).map(_.weight).sum
    // Per-job activity flag. The `timeDelayed` ProgressManager schedules
    // emits up to 5s out — if a fast job completes before the scheduled
    // emit fires, the emit would otherwise leak the previous job's message
    // into the global `WorkflowProgress` Var (the next job's name still
    // shows correctly because it comes from `runningId`, but the message
    // would be the stale one). Listener checks the flag and short-circuits
    // once `jobActive = false`. Set `false` after the deliberate
    // `p @= Progress(Some(1.0))` below so the final 100% update lands.
    @volatile var jobActive: Boolean = true
    val reaction = p.attachAndFire { p =>
      try {
        if (!jobActive) () else {
          val pv = p.value.map(v => math.max(math.min(v, 1.0), 0.0))
          val workflowProgress = (current + (pv.getOrElse(0.0) * job.weight)) / total
          val update = ProgressUpdate(
            workflow = workflow,
            step = job,
            stepProgress = pv,
            workflowProgress = workflowProgress,
            message = p.message
          )
          WorkflowProgress @= Some(update)
        }
      } catch {
        case t: Throwable => scribe.error(t)
      }
    }
    def detachReaction(): Unit = {
      jobActive = false
      try { p.reactions -= reaction; () } catch { case t: Throwable => scribe.error(t) }
    }
    val startTime = System.currentTimeMillis()
    // Per-workflow pause signal, registered for the duration of this step.
    // Initialized from the workflow record (a pause request may have been
    // persisted before this step's executeJob started, e.g. across a server
    // restart). pause(workflowId) flips this for in-flight steps.
    val pauseRef: AtomicBoolean = new AtomicBoolean(workflow.pauseRequested)
    pauseRefs.put(workflow._id, pauseRef)
    def unregisterPauseRef(): Unit = { pauseRefs.remove(workflow._id, pauseRef); () }
    addHistory(workflow._id, WorkflowActivity.StepStarted(job.id), txn).flatMap { workflow =>
      p @= Progress()
      val ctx: JobContext = job match {
        case sj: StatefulJob[?, ?] =>
          new StatefulJobContextImpl(workflow, sj, txn, pauseRef)
        case _ =>
          new JobContext {
            override def updateStepsInTxn(workflowId: Id[Workflow], newSteps: List[Step]): Task[Workflow] =
              updateStepsIn(txn, workflowId, newSteps)
          }
      }
      val baseTask = job.executeToJsonContextualized(workflow, pm, ctx)
      val executionTask = job.executionTimeoutMs match {
        case Some(timeout) =>
          Task.defer {
            val latch = new java.util.concurrent.CountDownLatch(1)
            @volatile var result: Either[Throwable, Json] = Left(new java.util.concurrent.TimeoutException(s"Step ${job.name} timed out after ${timeout}ms"))
            val worker = Thread.startVirtualThread { () =>
              try {
                result = Right(baseTask.sync())
              } catch {
                case _: InterruptedException =>
                  result = Left(new java.util.concurrent.TimeoutException(s"Step ${job.name} timed out after ${timeout}ms"))
                case t: Throwable =>
                  result = Left(t)
              } finally {
                latch.countDown()
              }
            }
            if (!latch.await(timeout, java.util.concurrent.TimeUnit.MILLISECONDS)) {
              worker.interrupt()
              latch.await() // Wait for clean shutdown after interrupt
            }
            result match {
              case Right(json) => Task.pure(json)
              case Left(t) => Task.error(t)
            }
          }
        case None => baseTask
      }
      executionTask.flatMap { payload =>
        p @= Progress(Some(1.0))
        detachReaction()
        unregisterPauseRef()
        val durationMs = System.currentTimeMillis() - startTime
        modify(workflow._id, txn) { workflow =>
          val result = StepResult(job.id, job.name, StepResultStatus.Completed, output = Some(payload), durationMs = durationMs)
          Task.pure(addStepResult(workflow, result).copy(
            runningId = None,
            completed = job.id :: workflow.completed,
            payloads = workflow.payloads + (job.id -> payload),
            // Thread the payload into a named workflow variable when the job declares one, so a
            // later step can reference it via {{name}} — the single-step analogue of Loop's
            // outputVariable. No declaration leaves variables untouched.
            variables = job.outputVariable.fold(workflow.variables)(v => workflow.variables + (v -> payload)),
            // A resumed step that completes successfully consumes its checkpoint.
            pauseCheckpoint = None,
            history = WorkflowHistory(WorkflowActivity.StepSuccess(job.id)) :: workflow.history,
          ))
        }.flatTap(wf => onStepCompleted(wf, job.id, success = true))
      }.handleError { throwable =>
        // A step that fails while its workflow is being cancelled ends the workflow as cancelled.
        def endCancelled(t: Throwable): Task[Workflow] = {
          p @= Progress(Some(1.0))
          detachReaction()
          unregisterPauseRef()
          val durationMs = System.currentTimeMillis() - startTime
          modify(workflow._id, txn) { wf =>
            val result = StepResult(job.id, job.name, StepResultStatus.Failed, durationMs = durationMs, error = Some(t.getMessage),
              failure = StepFailure.of(t))
            Task.pure(addStepResult(wf, result).copy(
              runningId = None,
              completed = job.id :: wf.completed,
              history = WorkflowHistory(WorkflowActivity.Completed(false)) :: WorkflowHistory(WorkflowActivity.Cancelled) :: wf.history
            ))
          }.flatTap(wf => onStepCompleted(wf, job.id, success = false))
        }
        throwable match {
          case _: JobPausedException =>
            // StatefulJobContext.checkpoint already persisted pauseCheckpoint +
            // pausedStepId and wrote the Paused activity. Re-queue this step at
            // the head, clear runningId + pauseRequested, exit cleanly.
            p @= Progress(None)
            detachReaction()
            unregisterPauseRef()
            modify(workflow._id, txn) { wf =>
              Task.pure(wf.copy(
                runningId = None,
                queue = job.id :: wf.queue,
                pauseRequested = false
              ))
            }
          case _ if cancelRequests.contains(workflow._id) =>
            logger.info(s"Step ${job.name} ended by its workflow's cancellation").flatMap(_ => endCancelled(throwable))
          case _ if attempt < job.retryCount =>
            val delay = job.retryBackoff.delayForAttempt(job.retryDelayMs, attempt)
            logger.warn(s"Step ${job.name} failed (attempt ${attempt + 1}/${job.retryCount}), retrying in ${delay}ms...").flatMap { _ =>
              p @= Progress(None)
              detachReaction()
              addHistory(workflow._id, WorkflowActivity.StepRetrying(job.id, attempt + 1, job.retryCount), txn).flatMap { wf =>
                Task.sleep(delay.millis).flatMap { _ =>
                  if (cancelRequests.contains(workflow._id)) endCancelled(throwable)
                  else runJob(wf, job, txn, attempt + 1)
                }
              }
            }
          case _ if job.continueOnError =>
            logger.error(s"Step ${job.name} failed, continuing", throwable).flatMap { _ =>
              p @= Progress(Some(1.0))
              detachReaction()
              unregisterPauseRef()
              val durationMs = System.currentTimeMillis() - startTime
              modify(workflow._id, txn) { workflow =>
                val result = StepResult(job.id, job.name, StepResultStatus.Failed, durationMs = durationMs, error = Some(throwable.getMessage),
                  failure = StepFailure.of(throwable))
                Task.pure(addStepResult(workflow, result).copy(
                  runningId = None,
                  completed = job.id :: workflow.completed,
                  history = WorkflowHistory(WorkflowActivity.StepFailure(job.id, s"${job.name} failed with ${throwable.getMessage}")) :: workflow.history,
                ))
              }.flatTap(wf => onStepCompleted(wf, job.id, success = false))
            }
          case _ =>
            logger.error(s"Step ${job.name} failed", throwable).flatMap { _ =>
              p @= Progress(Some(1.0))
              detachReaction()
              unregisterPauseRef()
              val durationMs = System.currentTimeMillis() - startTime
              modify(workflow._id, txn) { workflow =>
                val result = StepResult(job.id, job.name, StepResultStatus.Failed, durationMs = durationMs, error = Some(throwable.getMessage),
                  failure = StepFailure.of(throwable))
                Task.pure(addStepResult(workflow, result).copy(
                  runningId = None,
                  completed = job.id :: workflow.completed,
                  history =
                    WorkflowHistory(WorkflowActivity.Completed(false)) ::
                      WorkflowHistory(WorkflowActivity.StepFailure(job.id, s"${job.name} failed with ${throwable.getMessage}")) ::
                      workflow.history,
                ))
              }.flatTap(wf => onStepCompleted(wf, job.id, success = false))
            }
        }
      }
    }
  }

  private def enterTriggerWait(workflow: Workflow,
                                trigger: Trigger,
                                txn: Transaction[Workflow, WorkflowModel]): Task[Workflow] = {
    for {
      regPayload <- trigger.register(workflow)
      _ <- addHistory(workflow._id, WorkflowActivity.WaitingOnTrigger(trigger.id), txn)
      wf <- modify(workflow._id, txn) { wf =>
        Task.pure(wf.copy(
          runningId = None,
          waitingStepId = Some(trigger.id),
          waitingSince = Some(System.currentTimeMillis()),
          payloads = wf.payloads + (trigger.id -> regPayload)
        ))
      }
    } yield wf
  }

  private def enterApprovalWait(workflow: Workflow,
                                 approval: Approval,
                                 txn: Transaction[Workflow, WorkflowModel]): Task[Workflow] = {
    for {
      _ <- approval.onWaiting(workflow)
      _ <- addHistory(workflow._id, WorkflowActivity.WaitingOnApproval(approval.id), txn)
      wf <- modify(workflow._id, txn) { wf =>
        Task.pure(wf.copy(
          runningId = None,
          waitingStepId = Some(approval.id),
          waitingSince = Some(System.currentTimeMillis())
        ))
      }
    } yield wf
  }

  private def evaluateCondition(workflow: Workflow,
                                 condition: Condition,
                                 txn: Transaction[Workflow, WorkflowModel]): Task[Workflow] = {
    val startTime = System.currentTimeMillis()
    addHistory(workflow._id, WorkflowActivity.StepStarted(condition.id), txn).flatMap { wf =>
      condition.evaluate(wf).attempt.flatMap {
        case scala.util.Success(result) =>
          val targetId = if (result) condition.onTrue else condition.onFalse
          val outcome = ConditionOutcome(value = result, branch = if (result) ConditionBranch.Then else ConditionBranch.Else,
            targetStepId = targetId, tested = condition.tested)
          for {
            _ <- addHistory(wf._id, WorkflowActivity.BranchTaken(condition.id, targetId), txn)
            updated <- modify(wf._id, txn) { w =>
              // The branch taken runs next, once; the branch not taken leaves the queue.
              val branches = Set(condition.onTrue, condition.onFalse)
              val stepResult = StepResult(condition.id, condition.name, StepResultStatus.Completed,
                durationMs = System.currentTimeMillis() - startTime, condition = Some(outcome))
              Task.pure(addStepResult(w, stepResult).copy(
                runningId = None,
                completed = condition.id :: w.completed,
                queue = targetId :: w.queue.filterNot(branches.contains)
              ))
            }
            result <- recurseWorkflow(updated, txn)
          } yield result
        case scala.util.Failure(throwable) =>
          logger.error(s"Condition ${condition.name} failed", throwable).flatMap { _ =>
            modify(wf._id, txn) { w =>
              val stepResult = StepResult(condition.id, condition.name, StepResultStatus.Failed,
                durationMs = System.currentTimeMillis() - startTime, error = Some(throwable.getMessage),
                failure = StepFailure.of(throwable))
              Task.pure(addStepResult(w, stepResult).copy(
                runningId = None,
                completed = condition.id :: w.completed,
                history =
                  WorkflowHistory(WorkflowActivity.Completed(false)) ::
                    WorkflowHistory(WorkflowActivity.StepFailure(condition.id, s"${condition.name} failed with ${throwable.getMessage}")) ::
                    w.history
              ))
            }.flatTap(w => onStepCompleted(w, condition.id, success = false))
          }
      }
    }
  }

  private def executeParallel(workflow: Workflow,
                               parallel: Parallel,
                               txn: Transaction[Workflow, WorkflowModel]): Task[Workflow] = {
    addHistory(workflow._id, WorkflowActivity.StepStarted(parallel.id), txn).flatMap { wf =>
      val branchTasks = parallel.branches.map { branchStepIds =>
        executeBranch(wf, branchStepIds, txn)
      }
      val joinTask: Task[List[Workflow]] = parallel.joinMode match {
        case JoinMode.All => Task.sequence(branchTasks)
        case JoinMode.Any =>
          // Race all branches — return the first to complete
          Task.defer {
            val result = new java.util.concurrent.atomic.AtomicReference[Option[Workflow]](None)
            val latch = new java.util.concurrent.CountDownLatch(1)
            branchTasks.foreach { task =>
              Task {
                val wf = task.sync()
                if (result.compareAndSet(None, Some(wf))) {
                  latch.countDown()
                }
              }.start()
            }
            latch.await()
            Task.pure(List(result.get.get))
          }
      }
      joinTask.flatMap { results =>
        val mergedPayloads = results.flatMap(_.payloads).toMap
        modify(wf._id, txn) { w =>
          Task.pure(w.copy(
            runningId = None,
            completed = parallel.id :: w.completed,
            payloads = w.payloads ++ mergedPayloads,
            history = WorkflowHistory(WorkflowActivity.StepSuccess(parallel.id)) :: w.history
          ))
        }
      // Surface the Parallel container itself as a completed step.
      }.flatTap(wf => onStepCompleted(wf, parallel.id, success = true).handleError(_ => Task.unit))
        .flatMap(recurseWorkflow(_, txn))
    }
  }

  private def executeBranch(workflow: Workflow,
                             stepIds: List[Id[Step]],
                             txn: Transaction[Workflow, WorkflowModel]): Task[Workflow] = {
    // Execute steps in the branch sequentially
    val branchWorkflow = workflow.copy(queue = stepIds, runningId = None)
    stepIds.foldLeft(Task.pure(branchWorkflow)) { (wfTask, stepId) =>
      wfTask.flatMap { wf =>
        wf.byStepId(stepId) match {
          case Some(job: Job[?]) => executeBranchJob(wf, job, txn, attempt = 0)
          case _                 => Task.pure(wf)
        }
      }
    }
  }

  /**
   * Run one Loop-body / Parallel-branch [[Job]] with the SAME failure handling
   * top-level [[executeJob]] gets — `retryCount` retries with backoff, then
   * `continueOnError` to record the failure and proceed. Previously a branch
   * step's body ran `executeToJson` raw, so a transient provider error in a
   * loop iteration propagated straight to `runNextScheduled` and crashed the
   * ENTIRE run (every remaining iteration abandoned). A non-`continueOnError`
   * failure still propagates here — `executeLoop` catches it and isolates it to
   * the single iteration, so one bad item never nukes the loop.
   */
  private def executeBranchJob(wf: Workflow,
                               job: Job[?],
                               txn: Transaction[Workflow, WorkflowModel],
                               attempt: Int): Task[Workflow] = {
    val p = Var(Progress(None))
    val pm = ProgressManager(p)
    job.executeToJson(wf, pm).map { payload =>
      wf.copy(
        completed = job.id :: wf.completed,
        payloads = wf.payloads + (job.id -> payload),
        // Thread a body/branch step's outputVariable into `variables` so a
        // LATER step in the same Loop iteration / Parallel branch can
        // reference it via {{var}} — exactly as top-level executeJob does.
        // Without this only the loop's itemVariable resolved; a sibling
        // step's output came through as the unresolved literal.
        variables = job.outputVariable.fold(wf.variables)(v => wf.variables + (v -> payload))
      )
    }
    // Fire the step-completed hook for every body/branch step, not just top-level Jobs. Loop
    // iterations and Parallel branches do their work here; without this a workflow whose
    // steps run inside a Loop/Parallel emits zero `onStepCompleted` events, so its per-item
    // progress is invisible to observers driving progress UIs off the hook.
    .flatTap(updated => onStepCompleted(updated, job.id, success = true).handleError(_ => Task.unit))
    .handleError { throwable =>
      throwable match {
        case _ if attempt < job.retryCount =>
          val delay = job.retryBackoff.delayForAttempt(job.retryDelayMs, attempt)
          logger.warn(s"Branch step ${job.name} failed (attempt ${attempt + 1}/${job.retryCount}), retrying in ${delay}ms...").flatMap { _ =>
            addHistory(wf._id, WorkflowActivity.StepRetrying(job.id, attempt + 1, job.retryCount), txn).flatMap { w =>
              Task.sleep(delay.millis).flatMap(_ => executeBranchJob(w, job, txn, attempt + 1))
            }
          }
        case _ if job.continueOnError =>
          logger.error(s"Branch step ${job.name} failed, continuing", throwable).flatMap { _ =>
            modify(wf._id, txn) { w =>
              val result = StepResult(job.id, job.name, StepResultStatus.Failed, error = Some(throwable.getMessage),
                  failure = StepFailure.of(throwable))
              Task.pure(addStepResult(w, result).copy(
                completed = job.id :: w.completed,
                payloads = w.payloads + (job.id -> Null),
                history = WorkflowHistory(WorkflowActivity.StepFailure(job.id, s"${job.name} failed with ${throwable.getMessage}")) :: w.history
              ))
            }.flatTap(w => onStepCompleted(w, job.id, success = false).handleError(_ => Task.unit))
          }
        // No retries left and not continue-on-error: propagate so the caller
        // decides. `executeLoop` isolates this to the current iteration; a
        // Parallel branch (or any other caller) fails the run as before.
        case _ => Task.error(throwable)
      }
    }
  }

  /** Coerce a loop source value into iteration items:
    *   - a JSON array iterates as-is;
    *   - a string splits into non-empty, trimmed lines (a text blob from a
    *     discovery step such as `grep`/`glob`);
    *   - an object exposes a text blob via a `text` field (split into lines)
    *     or a list via its first array field (`{"results":[...]}`,
    *     `{"files":[...]}`);
    *   - anything else yields no items. */
  private[strider] def loopItems(json: Json): Vector[Json] = json match {
    case Arr(values, _) => values
    case Str(s, _)      => splitTextLines(s)
    case Obj(map) =>
      map.get("text") match {
        case Some(Str(s, _)) => splitTextLines(s)
        case _               => map.values.collectFirst { case Arr(values, _) => values }.getOrElse(Vector.empty)
      }
    case _ => Vector.empty
  }

  private def splitTextLines(s: String): Vector[Json] =
    s.linesIterator.map(_.trim).filter(_.nonEmpty).map(line => (str(line): Json)).toVector

  private def executeLoop(workflow: Workflow,
                           loop: Loop,
                           txn: Transaction[Workflow, WorkflowModel]): Task[Workflow] = {
    addHistory(workflow._id, WorkflowActivity.StepStarted(loop.id), txn).flatMap { wf =>
      // Coerce the loop source into items. A discovery step's result is
      // already threaded here (its payload, and its `output` variable), but
      // it isn't always a JSON array: `grep`/`glob` yield a text blob
      // (`{"text":"A\nB"}`); coalesced messages yield `{"results":[...]}`.
      // Accept those shapes so `find -> Loop -> act` composes without the
      // author hand-building an array; a plain array is used as-is.
      val items = wf.variables.get(loop.itemsVariable).fold(Vector.empty[Json])(loopItems)
      // Save variables that will be overwritten by loop iteration (for scope isolation)
      val savedVarNames = Set(loop.itemVariableName, s"${loop.itemVariableName}_index", s"${loop.itemVariableName}_total")
      val savedVars = wf.variables.filter { case (k, _) => savedVarNames.contains(k) }

      // #393 — abort once a loop fails the SAME way this many times in a row.
      // A flaky one-off must isolate-and-continue (#389), but K consecutive
      // identical-signature failures is a systematically mis-wired loop: keep
      // isolating and the run grinds invisibly through every item with the same
      // error and never surfaces. Aborting fails the run → the terminal-wake
      // (#390) hands the scheduling agent the repeated error to fix and re-run.
      val systematicFailureThreshold = 3
      // Accumulator: (workflow, per-iteration results, consecutive-failure streak,
      // last failure signature). The streak resets to 0 on any success.
      val seed = (wf, Vector.empty[Json], 0, Option.empty[String])
      val resultsTask = items.zipWithIndex.foldLeft(Task.pure(seed)) { case (acc, (item, index)) =>
        acc.flatMap { case (currentWf, results, consecFails, lastSig) =>
          addHistory(currentWf._id, WorkflowActivity.LoopIteration(loop.id, index), txn).flatMap { iterWf =>
            val iterVars = iterWf.variables +
              (loop.itemVariableName -> item) +
              (s"${loop.itemVariableName}_index" -> fabric.num(index)) +
              (s"${loop.itemVariableName}_total" -> fabric.num(items.size))
            val iterWorkflow = modify(iterWf._id, txn)(w => Task.pure(w.copy(variables = iterVars)))
            iterWorkflow.flatMap { w =>
              executeBranch(w, loop.bodySteps, txn).map { branchResult =>
                val output = branchResult.completed.headOption.flatMap(branchResult.payloads.get).getOrElse(Null)
                (branchResult, results :+ output, 0, Option.empty[String]) // success resets the streak
              }.handleError { throwable =>
                val sig    = Option(throwable.getMessage).getOrElse(throwable.getClass.getName)
                val streak = if (lastSig.contains(sig)) consecFails + 1 else 1
                if (streak >= systematicFailureThreshold) {
                  // Systematic failure — stop isolating and abort the run.
                  logger.error(s"Loop ${loop.id.value}: $streak consecutive identical failures — aborting run (systematic, not flaky)", throwable).flatMap { _ =>
                    Task.error(new RuntimeException(
                      s"Loop '${loop.id.value}' failed $streak iterations in a row with the same error — aborting the run " +
                        s"(systematic failure, not a flaky item): ${throwable.getMessage}"))
                  }
                } else {
                  // #389 — isolate a body failure to THIS iteration and carry on.
                  logger.error(s"Loop ${loop.id.value} iteration $index failed, continuing", throwable).flatMap { _ =>
                    addHistory(iterWf._id, WorkflowActivity.StepFailure(loop.id, s"iteration $index failed with ${throwable.getMessage}"), txn).map { w2 =>
                      (w2, results :+ (Obj("error" -> str(throwable.getMessage)): Json), streak, Some(sig))
                    }
                  }
                }
              }
            }
          }
        }
      }.map { case (w, results, _, _) => (w, results) }
      resultsTask.flatMap { case (loopWf, results) =>
        val resultJson = fabric.arr(results: _*)
        modify(loopWf._id, txn) { w =>
          // Restore saved variables and remove loop-scoped ones, then add results
          val restoredVars = (w.variables -- savedVarNames) ++ savedVars + (loop.outputVariable -> resultJson)
          Task.pure(w.copy(
            runningId = None,
            completed = loop.id :: w.completed,
            payloads = w.payloads + (loop.id -> resultJson),
            variables = restoredVars,
            history = WorkflowHistory(WorkflowActivity.StepSuccess(loop.id)) :: w.history
          ))
        }
      // Surface the Loop container itself as a completed step (one event when the whole loop finishes,
      // in addition to the per-iteration body-step events from executeBranch).
      }.flatTap(wf => onStepCompleted(wf, loop.id, success = true).handleError(_ => Task.unit))
        .flatMap(recurseWorkflow(_, txn))
    }
  }

  private def executeSubWorkflow(parentWorkflow: Workflow,
                                  sub: SubWorkflow,
                                  txn: Transaction[Workflow, WorkflowModel]): Task[Workflow] = {
    implicit val sRW: RW[Step] = collection.model.stepRW
    val resolvedSteps = sub.childSteps
    val child = Workflow(
      name = sub.childName,
      steps = resolvedSteps,
      scheduled = System.currentTimeMillis(),
      queue = resolvedSteps.map(_.id),
      sourceId = parentWorkflow.sourceId,
      variables = sub.inputVariables,
      parentRunId = Some(parentWorkflow._id),
      history = List(
        WorkflowHistory(WorkflowActivity.Scheduled(System.currentTimeMillis())),
        WorkflowHistory(WorkflowActivity.Created)
      )
    )
    for {
      _ <- addHistory(parentWorkflow._id, WorkflowActivity.ChildWorkflowStarted(sub.id, child._id), txn)
      inserted <- txn.insert(child)
      // Execute child inline to avoid deadlock with maxConcurrentWorkflows
      _ <- executeWorkflow(inserted, txn)
      finished <- txn.get(child._id).map(_.get)
      _ <- addHistory(parentWorkflow._id, WorkflowActivity.ChildWorkflowCompleted(sub.id, child._id, finished.status == WorkflowStatus.Success), txn)
      wf <- modify(parentWorkflow._id, txn) { w =>
        val childPayload = finished.payload.getOrElse(Null)
        Task.pure(w.copy(
          runningId = None,
          completed = sub.id :: w.completed,
          payloads = w.payloads + (sub.id -> childPayload),
          history = WorkflowHistory(WorkflowActivity.StepSuccess(sub.id)) :: w.history
        ))
      }
      result <- recurseWorkflow(wf, txn)
    } yield result
  }

  private def executeRecycle(workflow: Workflow,
                              txn: Transaction[Workflow, WorkflowModel]): Task[Workflow] = {
    val recycle = workflow.running.collect { case r: Recycle => r }
    val currentCount = workflow.variables.get("_recycleCount").flatMap(j => scala.util.Try(j.asInt).toOption).getOrElse(0) + 1
    val maxExec = recycle.map(_.maxExecutions).getOrElse(0)

    // Check if we've reached the execution limit
    if (maxExec > 0 && currentCount >= maxExec) {
      scribe.info(s"[WORKFLOW] Recycle limit reached ($currentCount/$maxExec) for ${workflow.name}")
      // Don't recycle — complete the workflow instead
      for {
        _ <- addHistory(workflow._id, WorkflowActivity.Completed(success = true), txn)
        wf <- modify(workflow._id, txn) { wf =>
          Task.pure(wf.copy(
            runningId = None,
            completed = workflow.runningId.toList ::: wf.completed
          ))
        }
      } yield wf
    } else {
      // Resolve parent to get fresh steps if available
      resolveParent(workflow.sourceId).flatMap { parentOpt =>
        val freshSteps = parentOpt.map(_.workflow.steps).getOrElse(workflow.steps)
        // If parent has triggers, ensure Recycle step is preserved
        val stepsWithRecycle = if (freshSteps.exists(_.isInstanceOf[Recycle])) {
          freshSteps
        } else {
          recycle.map(r => freshSteps :+ r).getOrElse(freshSteps)
        }
        // Reset to only the default variable values from the definitions, but carry _recycleCount
        val defaultVars = workflow.variableDefs.flatMap(vd => vd.defaultValue.map(vd.name -> _)).toMap
        val fresh = Workflow(
          name = workflow.name,
          steps = stepsWithRecycle,
          scheduled = System.currentTimeMillis(),
          queue = stepsWithRecycle.map(_.id),
          sourceId = workflow.sourceId,
          variableDefs = workflow.variableDefs,
          variables = defaultVars + ("_recycleCount" -> fabric.num(currentCount)),
          priority = workflow.priority,
          parentRunId = workflow.parentRunId,
          concurrency = workflow.concurrency,
          history = List(
            WorkflowHistory(WorkflowActivity.Scheduled(System.currentTimeMillis())),
            WorkflowHistory(WorkflowActivity.Created)
          )
        )
        // The copy is due at once while this run is still finishing: it waits for this run rather than colliding.
        continuations.put(fresh._id, workflow._id)
        collection.transaction(_.insert(fresh)).flatMap { _ =>
          changed @= true
          // Continue the current workflow (Recycle step is done, workflow proceeds to completion)
          modify(workflow._id, txn) { wf =>
            Task.pure(wf.copy(
              runningId = None,
              completed = workflow.runningId.toList ::: wf.completed
            ))
          }
        }.flatMap(recurseWorkflow(_, txn))
      }
    }
  }

  def modify(workflowId: Id[Workflow], transaction: Transaction[Workflow, WorkflowModel])
            (f: Workflow => Task[Workflow]): Task[Workflow] = collection.lock(workflowId, Task.pure(None)) { _ =>
    // The store's own modify keeps the record locked until its transaction ends, and a run's transaction stays open for
    // the whole run: cancel, pause and unpause would wait for it. The lock is held here to the commit instead.
    transaction.modify(workflowId, establishLock = false) {
      case Some(workflow) => f(workflow).map { w =>
        Some(w.copy(modified = Timestamp()))
      }
      case None => logger.error(s"Workflow not found $workflowId").map(_ => None)
    }.flatMap { w =>
      transaction.commit.map(_ => w)
    }
  }.map(_.get)

  def addHistory(workflowId: Id[Workflow],
                 activity: WorkflowActivity,
                 transaction: Transaction[Workflow, WorkflowModel]): Task[Workflow] = modify(workflowId, transaction) { workflow =>
    Task.pure(workflow.copy(history = WorkflowHistory(activity) :: workflow.history))
  }

  private def addStepResult(workflow: Workflow, result: StepResult): Workflow = {
    workflow.copy(stepResults = result :: workflow.stepResults)
  }

  /** Settle a run that threw an unexpected exception escaping the per-step
    * failure handling. Mirrors the normal job-failure path: record
    * a `StepFailure` (the running step, if any) + `Completed(false)` in history
    * — which derives `finished` + `Failure` status — clear `runningId`, then
    * invoke [[onWorkflowFailed]] so observers see a terminal outcome instead of
    * a stale "running" row. No-op if the run already settled. */
  private def markFailedUnexpectedly(workflowId: Id[Workflow],
                                     throwable: Throwable,
                                     transaction: Transaction[Workflow, WorkflowModel]): Task[Unit] =
    transaction.get(workflowId).flatMap {
      case Some(wf) if !wf.finished =>
        modify(workflowId, transaction) { w =>
          val failureNote = w.runningId
            .map(id => WorkflowHistory(WorkflowActivity.StepFailure(id, s"failed unexpectedly: ${throwable.getMessage}")))
            .toList
          Task.pure(w.copy(
            runningId = None,
            history = WorkflowHistory(WorkflowActivity.Completed(false)) :: failureNote ::: w.history
          ))
        }.flatMap(updated => onWorkflowFailed(updated))
      case _ => Task.unit
    }

  private def unregisterIfTrigger(workflow: Workflow, stepId: Id[Step]): Task[Unit] = {
    workflow.byStepId(stepId) match {
      case Some(trigger: Trigger) => trigger.unregister(workflow)
      case _ => Task.unit
    }
  }

  /** Find all non-finished workflow instances spawned from a given parent. */
  def activeBySourceId(sourceId: Id[WorkflowParent]): Task[List[Workflow]] =
    collection.transaction(_.query.filter(w => w.finished === false && w.sourceId === sourceId).toList)

  /** Update the steps of a running workflow instance in place.
    * Recomputes the queue to include only steps not yet completed. */
  def updateSteps(workflowId: Id[Workflow], newSteps: List[Step]): Task[Workflow] =
    collection.transaction { txn =>
      updateStepsIn(txn, workflowId, newSteps)
    }

  /** Same as [[updateSteps]] but uses the supplied transaction
    * instead of opening a fresh one. Lets a job's execute body
    * mutate the workflow's queue WITHIN the runner's own
    * transaction so the new queue is visible to the runner's
    * post-execute modify (which would otherwise read its txn-cached
    * pre-update snapshot and clobber the change).
    *
    * Filters both `completed` AND `runningId` out of the new
    * queue: when called from inside a job's execute the running
    * step isn't yet in `completed`, but it's also already running —
    * including its id in the queue would cause Strider's runner to
    * pop and re-run it after settle. */
  def updateStepsIn(txn: Transaction[Workflow, WorkflowModel],
                    workflowId: Id[Workflow],
                    newSteps: List[Step]): Task[Workflow] =
    modify(workflowId, txn) { wf =>
      val excluded = (wf.completed ++ wf.runningId.toList).toSet
      val newQueue = newSteps.map(_.id).filterNot(excluded.contains)
      Task.pure(wf.copy(steps = newSteps, queue = newQueue))
    }

  /** Propagate step changes from a parent to all active workflow instances.
    * Returns which instances were updated in-place and which need user decision. */
  def propagateChanges(sourceId: Id[WorkflowParent], newSteps: List[Step])(implicit stepRW: RW[Step]): Task[PropagationResult] = {
    activeBySourceId(sourceId).flatMap { activeRuns =>
      val results = activeRuns.map { wf =>
        if (wf.runningId.isDefined) {
          // Currently executing a step — skip, will pick up changes on next recycle
          Task.pure((0, Option.empty[Id[Workflow]]))
        } else if (wf.completed.isEmpty) {
          // Hasn't started any steps yet — safe to update all
          updateSteps(wf._id, newSteps).map(_ => (1, Option.empty[Id[Workflow]]))
        } else {
          // Has completed steps — check if any completed steps changed
          val completedSteps = wf.completed.flatMap(id => wf.steps.find(_.id == id))
          val newStepsByPosition = newSteps.take(completedSteps.size)
          val allMatch = completedSteps.zip(newStepsByPosition).forall { case (old, updated) =>
            StepFingerprint.matches(old, updated)
          }
          if (allMatch) {
            // Completed steps unchanged — safe to update remaining
            updateSteps(wf._id, newSteps).map(_ => (1, Option.empty[Id[Workflow]]))
          } else {
            // Completed steps changed — needs user decision
            Task.pure((0, Some(wf._id)))
          }
        }
      }
      Task.sequence(results).map { pairs =>
        PropagationResult(
          updatedInPlace = pairs.map(_._1).sum,
          needsDecision = pairs.flatMap(_._2)
        )
      }
    }
  }

  /** Resolve a conflict for workflow runs where completed steps were changed. */
  def resolveConflict(runIds: List[Id[Workflow]], action: ConflictAction, sourceId: Id[WorkflowParent]): Task[Unit] = {
    action match {
      case ConflictAction.Stop =>
        Task.sequence(runIds.map(cancel)).unit
      case ConflictAction.Restart =>
        resolveParent(sourceId).flatMap {
          case Some(parent) =>
            val steps = parent.workflow.steps
            Task.sequence(runIds.map(cancel)).flatMap { _ =>
              schedule(parent.workflow.name, steps, sourceId).unit
            }
          case None =>
            Task.sequence(runIds.map(cancel)).unit
        }
      case ConflictAction.ApplyRemaining =>
        resolveParent(sourceId).flatMap {
          case Some(parent) =>
            Task.sequence(runIds.map(id => updateSteps(id, parent.workflow.steps))).unit
          case None => Task.unit
        }
    }
  }

  /** Request a cooperative pause of the workflow.
    *
    * If the running step is a [[StatefulJob]] that calls
    * `ctx.checkpoint(state)` periodically, it will see the request on its
    * next checkpoint call, persist its state, and exit via
    * [[JobPausedException]] — the workflow transitions to Paused with the
    * paused step at the head of the queue.
    *
    * If the running step is a plain [[Job]] (or any other step), pause is
    * deferred until that step completes — the workflow then transitions to
    * Paused at the next step boundary in [[recurseWorkflow]]. */
  def pause(workflowId: Id[Workflow]): Task[Workflow] = {
    collection.transaction { txn =>
      txn.get(workflowId).flatMap {
        case Some(workflow) if !workflow.finished && !workflow.paused =>
          modify(workflow._id, txn) { wf =>
            Task.pure(wf.copy(
              pauseRequested = true,
              history = WorkflowHistory(WorkflowActivity.PauseRequested(wf.runningId)) :: wf.history
            ))
          }.map { wf =>
            // Mirror to the in-memory flag so a running StatefulJob sees the
            // request without re-reading the DB on every checkpoint call.
            Option(pauseRefs.get(wf._id)).foreach(_.set(true))
            wf
          }
        case Some(workflow) =>
          Task.pure(workflow)
        case None =>
          Task.error(UserException(s"Workflow $workflowId not found"))
      }
    }
  }

  /** Whether a pause/stop has been requested for a currently-running step of this workflow. Reads
    * the in-memory per-workflow pause flag registered for the duration of an in-flight step, so a
    * plain [[Job]] (not just a [[StatefulJob]] with a context) can poll it and drain gracefully. */
  def isPausing(workflowId: Id[Workflow]): Boolean =
    Option(pauseRefs.get(workflowId)).exists(_.get())

  /** Resume a paused workflow.
    *
    * Clears `pausedStepId` so the runner picks the workflow up; the paused
    * step is already at the head of the queue (re-queued by the runner when
    * the pause took effect). `pauseCheckpoint` is left in place — the
    * resuming [[StatefulJob]] reads it via `ctx.resumeFrom` and clears it on
    * successful completion. */
  def unpause(workflowId: Id[Workflow]): Task[Workflow] = {
    collection.transaction { txn =>
      txn.get(workflowId).flatMap {
        case Some(workflow) if workflow.paused =>
          modify(workflow._id, txn) { wf =>
            Task.pure(wf.copy(
              pauseRequested = false,
              pausedStepId = None,
              history = WorkflowHistory(WorkflowActivity.Unpaused) :: wf.history
            ))
          }.map { wf =>
            changed @= true
            wf
          }
        case Some(workflow) =>
          Task.pure(workflow)
        case None =>
          Task.error(UserException(s"Workflow $workflowId not found"))
      }
    }
  }

  /** Runner-constructed [[StatefulJobContext]]. Reads/writes the workflow's
    * `pauseCheckpoint` field via the supplied txn, consults `pauseRef` for
    * the cooperative pause signal, and uses the job's `stateRW` to
    * serialize the typed state to/from Json.
    *
    * The State type is erased here (declared as `Any`) and recovered by the
    * unsafe cast in `StatefulJob.executeToJsonContextualized`. The runner
    * is the only construction site, so the cast is safe by construction. */
  private class StatefulJobContextImpl(
    initialWorkflow: Workflow,
    job: StatefulJob[?, ?],
    txn: Transaction[Workflow, WorkflowModel],
    pauseRef: AtomicBoolean
  ) extends StatefulJobContext[Any] {
    private val stateRW: RW[Any] = job.stateRW.asInstanceOf[RW[Any]]

    override def resumeFrom: Option[Any] = {
      // Only honor the checkpoint when it was written by THIS step. After a
      // successful prior step, pauseCheckpoint is cleared; if a different
      // step paused, its pausedStepId would point elsewhere and we ignore.
      if (initialWorkflow.pausedStepId.contains(job.id) ||
          // Resume path: unpause cleared pausedStepId but left pauseCheckpoint.
          // If the workflow has a checkpoint AND no pausedStepId set AND this
          // step is the head (which the runner just popped), treat it as ours.
          (initialWorkflow.pausedStepId.isEmpty && initialWorkflow.pauseCheckpoint.isDefined)) {
        initialWorkflow.pauseCheckpoint.map(j => j.as[Any](using stateRW))
      } else {
        None
      }
    }

    override def checkpoint(state: => Any): Task[Boolean] = {
      // Fast path: no pause requested.
      if (!pauseRef.get()) Task.pure(false)
      // CAS gate: under parallel `par(N)` execution every worker can race
      // here. Only the first to flip wins the DB write; the rest still
      // return `true` so they also throw and exit the stream cleanly.
      else if (!pauseRef.compareAndSet(true, false)) Task.pure(true)
      else {
        val stateJson: Json = state.json(using stateRW)
        modify(initialWorkflow._id, txn) { wf =>
          Task.pure(wf.copy(
            pausedStepId = Some(job.id),
            pauseCheckpoint = Some(stateJson),
            history = WorkflowHistory(WorkflowActivity.Paused(Some(job.id), stateJson)) :: wf.history
          ))
        }.map(_ => true)
      }
    }

    override def updateStepsInTxn(workflowId: Id[Workflow], newSteps: List[Step]): Task[Workflow] =
      updateStepsIn(txn, workflowId, newSteps)
  }

  def dispose(): Task[Unit] = Task {
    // Clear keepAlive and return immediately — the monitor's loop checks it at
    // the top of each iteration and self-terminates. We deliberately do NOT
    // interrupt the monitor fiber: it runs the current step inline, so a hard
    // cancel would interrupt that step mid-work — typically inside a store
    // transaction — leaving a lock held and deadlocking the subsequent store
    // dispose. (This was a no-op `cancel` before rapid added real interruption;
    // it relied on keepAlive then, and does so explicitly now.) An in-flight
    // step is therefore abandoned — its workflow row stays `running` and is
    // recovered as crashed on the next manager start, which is the intended
    // shutdown-mid-run semantics.
    keepAlive = false
    activeCount.set(0)
    pauseRefs.clear()
    executing.clear()
    executingNames.clear()
    continuations.clear()
    cancelling.clear()
  }
}
