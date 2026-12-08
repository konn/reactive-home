{-# LANGUAGE ApplicativeDo #-}
{-# LANGUAGE Arrows #-}
{-# LANGUAGE DeriveAnyClass #-}
{-# LANGUAGE DerivingStrategies #-}
{-# LANGUAGE DerivingVia #-}
{-# LANGUAGE DisambiguateRecordFields #-}
{-# LANGUAGE DuplicateRecordFields #-}
{-# LANGUAGE LambdaCase #-}
{-# LANGUAGE OverloadedLabels #-}
{-# LANGUAGE OverloadedRecordDot #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RecordWildCards #-}

module Home.Reactive.App (
  defaultMainWith,
  application,
  cliOptsP,
  CLIOpts (..),
  Config (..),
  MackerelConfig (..),
  defaultMain,
) where

import Control.Applicative ((<**>))
import Control.Concurrent qualified as Thread
import Control.Concurrent.Async qualified as Async
import Control.Concurrent.STM qualified as STM
import Control.Exception (throwIO)
import Control.Exception.Safe (SomeException, handleAny)
import Control.Exception.Safe qualified as E
import Control.Monad (forM_)
import Control.Monad qualified as M
import Control.Monad.Trans.Class (lift)
import Data.Aeson qualified as A
import Data.Functor (void)
import Data.Generics.Labels ()
import Data.HashMap.Strict qualified as HM
import Data.Maybe (fromMaybe, isJust)
import Data.Text qualified as T
import Data.Text.Encoding qualified as TE
import Data.Time (defaultTimeLocale, getCurrentTime, getZonedTime)
import Data.Time.Format (formatTime)
import Effectful
import Effectful.Concurrent (Concurrent, runConcurrent, threadDelay)
import Effectful.Concurrent.Async (concurrently_)
import Effectful.Concurrent.STM (TQueue, atomically, flushTQueue, newTQueueIO, writeTQueue)
import Effectful.Console.ByteString (Console, runConsole)
import Effectful.Console.ByteString qualified as Console
import Effectful.Console.ByteString qualified as Eff
import Effectful.Dispatch.Static (unsafeEff_)
import Effectful.Network.Mqtt
import Effectful.Reader.Static (Reader, asks, runReader)
import Effectful.Wreq (Wreq, runWreq)
import Effectful.Wreq qualified as W
import FRP.Rhine
import GHC.Generics (Generic)
import Home.Reactive.App.Types (ParseResult (..))
import Home.Reactive.AutoLock
import Home.Reactive.ESPresense
import Home.Reactive.MQTT
import Home.Reactive.Metrics.Hometrics (HometricsConfig (..))
import Home.Reactive.Metrics.Mackerel
import Home.Reactive.Orphans ()
import Home.Reactive.ScheduledSwitch
import Home.Reactive.Sesame5
import Home.Reactive.SwitchBot
import Home.Reactive.SwitchBot.Runtime (runSwitchBot)
import Home.Reactive.Unlock
import Home.Reactive.Utils (changesS)
import Options.Applicative qualified as Opts
import System.Random (randomRIO)
import Toml hiding (first, map)

data Config = Config
  { host :: !(Maybe T.Text)
  , port :: !(Maybe Int)
  , clientId :: !(Maybe T.Text)
  , user :: !(Maybe T.Text)
  , password :: !(Maybe T.Text)
  , espresense :: !(Maybe ESPresenseConfig)
  , sesame :: !(Maybe SesameConfig)
  , mackerel :: !(Maybe MackerelConfig)
  , unlock :: !(Maybe UnlockConfig)
  , logLevel :: !(Maybe LogLevel)
  , mqtt :: !(Maybe MqttDevices)
  , switchbot :: !(Maybe SwitchBotConfig)
  , hometrics :: !(Maybe HometricsConfig)
  }
  deriving (Show, Eq, Ord, Generic)
  deriving (HasCodec) via TomlTable Config

data LogLevel = Debug | Info | Warning | Error
  deriving (Show, Eq, Ord, Generic, Enum, Bounded)

instance HasCodec LogLevel where
  hasCodec = enumBounded

data CLIOpts = CLIOpts {configFile :: !FilePath}
  deriving (Show, Eq, Ord, Generic)

cliOptsP :: Opts.ParserInfo CLIOpts
cliOptsP =
  Opts.info (p <**> Opts.helper) $
    Opts.fullDesc <> Opts.progDesc "Debug app" <> Opts.header "reactive-home"
  where
    p = do
      configFile <-
        Opts.strOption $
          Opts.long "config"
            <> Opts.short 'c'
            <> Opts.metavar "FILE"
            <> Opts.value "config.toml"
            <> Opts.showDefault
            <> Opts.help "Path to the configuration file (TOML format)"
      pure CLIOpts {..}

configCodec :: TomlCodec Config
configCodec = genericCodec

data HomeEnv = HomeEnv
  { mqtt :: {-# UNPACK #-} !MqttClient
  , mqttDevices :: !(Maybe MqttDevices)
  , sesame :: {-# UNPACK #-} !(Maybe SesameEnv)
  , espresense :: !(Maybe ESPresenseConfig)
  , mackerel :: !(Maybe MackerelConfig)
  , mackerelMetricsQueue :: !(TQueue MackerelMetrics)
  , unlock :: !(Maybe UnlockConfig)
  , logLevel :: !LogLevel
  }
  deriving (Generic)

reportErrors ::
  (Show e, Console :> es) =>
  ClSF (Eff es) cl (ParseResult e a) (Maybe a)
reportErrors = arrM \case
  ParseFailure err -> do
    lift $ Eff.putStrLn $ TE.encodeUtf8 $ T.pack $ "Error: " <> show err
    pure Nothing
  ParseSuccess a -> pure (Just a)
  Skipped -> pure Nothing

processSesame ::
  ( Reader HomeEnv :> es
  , Console :> es
  ) =>
  ClSF (Eff es) EffMqttClock Message (Maybe SesameStatus)
processSesame = proc msg -> do
  msess <- constMCl (asks @HomeEnv (.sesame)) -< ()
  parsed <- sesameStatuses -< (msess, msg)
  reported <- reportErrors -< parsed
  aggregateSesameStatus -< reported
  returnA -< reported

processESP ::
  (Console :> es) =>
  ClSF (Eff es) EffMqttClock Message (Maybe ESPStatus)
processESP = proc msg -> do
  reportErrors <-< parseESPStatusS -< msg

data MqttOutputs = MqttOutputs
  { mqttESPStatus :: !(Maybe ESPStatus)
  , mqttSesameStatus :: !(Maybe SesameStatus)
  , mqttSnapshot :: !MqttSnapshot
  }
  deriving (Show, Eq, Ord, Generic)

data AppTick = AppTick
  { tickESP :: !(Heartbeated ESPStatus)
  , tickSesame :: !(Heartbeated SesameStatus)
  , tickMqttSnapshot :: !MqttSnapshot
  }
  deriving (Show, Eq, Ord, Generic)

emptyMqttSnapshot :: MqttSnapshot
emptyMqttSnapshot = MqttSnapshot {switches = HM.empty}

processMqtt ::
  (Reader HomeEnv :> es, Console :> es, Concurrent :> es) =>
  ClSF (Eff es) EffMqttClock () MqttOutputs
processMqtt = proc () -> do
  msg <- tagS -< ()
  arrMCl (display Debug . T.show) -< msg
  ssm <- processSesame -< msg
  esp <- processESP -< msg
  arrMCl enqueueMackerelMetrics -< toMetrics ssm <> toMetrics esp
  devices <- constMCl (asks @HomeEnv (.mqttDevices)) -< ()
  mqttSnapshot <- case devices of
    Nothing -> returnA -< emptyMqttSnapshot
    Just {} -> hoistClSF withMqttDevices mqttSnapshotS -< msg
  returnA
    -<
      MqttOutputs
        { mqttESPStatus = esp
        , mqttSesameStatus = ssm
        , mqttSnapshot
        }

enqueueMackerelMetrics :: (Reader HomeEnv :> es, Concurrent :> es) => [MackerelMetrics] -> Eff es ()
enqueueMackerelMetrics [] = pure ()
enqueueMackerelMetrics metrics = do
  mcfg <- asks @HomeEnv (.mackerel)
  forM_ mcfg $ \_ -> do
    queue <- asks @HomeEnv (.mackerelMetricsQueue)
    atomically $ mapM_ (writeTQueue queue) metrics

withMqttDevices ::
  (Reader HomeEnv :> es) =>
  Eff (Reader MqttDevices : es) c -> Eff es c
withMqttDevices action = do
  cfg <- asks @HomeEnv (.mqttDevices)
  case cfg of
    Nothing -> error "MqttDevices not found in environment"
    Just mqttDevices -> runReader mqttDevices action

withESPConfig ::
  (Reader HomeEnv :> es) =>
  Eff (Reader ESPresenseConfig : es) c -> Eff es c
withESPConfig action = do
  cfg <- asks @HomeEnv (.espresense)
  case cfg of
    Nothing -> error "ESPConfig not found in environment"
    Just espCfg -> runReader espCfg action

type ESPHeartbeatClock es = IOClock (Eff es) (Millisecond 500)

type AppClock es = SeqClock EffMqttClock (ESPHeartbeatClock es)

appBuffer ::
  ResamplingBuffer
    (Eff es)
    EffMqttClock
    (ESPHeartbeatClock es)
    MqttOutputs
    AppTick
appBuffer =
  arr (\MqttOutputs {..} -> ((mqttESPStatus, mqttSnapshot), mqttSesameStatus))
    ^->> (dropNothingBuffer fifoUnbounded *-* keepLast emptyMqttSnapshot)
      *-* dropNothingBuffer fifoUnbounded
      >>-^ arr
        ( \((esp, mqttSnapshot), sesame) ->
            AppTick
              { tickESP = maybe Heartbeat Event esp
              , tickSesame = maybe Heartbeat Event sesame
              , tickMqttSnapshot = mqttSnapshot
              }
        )

dropNothingBuffer ::
  (Monad m) =>
  ResamplingBuffer m clIn clOut a b ->
  ResamplingBuffer m clIn clOut (Maybe a) b
dropNothingBuffer ResamplingBuffer {..} =
  ResamplingBuffer
    { put = \inputTime value state ->
        case value of
          Nothing -> pure state
          Just a -> put inputTime a state
    , get
    , buffer
    }

processHeartbeat ::
  ( Reader HomeEnv :> es
  , Console :> es
  , Mqtt :> es
  ) =>
  Duration ->
  [MqttScheduledSwitch] ->
  ClSF (Eff es) (ESPHeartbeatClock es) AppTick ()
processHeartbeat roomTimeout switches = proc tick -> do
  switchEvents <- scheduledSwitchEventsWithS publishSwitches switches -< ()
  void $ arrMCl (mapM_ (display Debug . ("Scheduled switch: " <>) . T.show)) -< switchEvents
  sesame <- constMCl (asks @HomeEnv (.sesame)) -< ()
  case sesame of
    Nothing -> returnA -< ()
    Just {} -> do
      result <- hoistClSF withSesameConfig autolockEventS -< (tick.tickMqttSnapshot, tick.tickSesame)
      void $ arrMCl (mapM_ (display Debug . renderAutoLockLog) . (.logs)) -< result
      void $ hoistClSF withSesameConfig (arrMCl handleAutoLockEvent) -< result.events
  mcfg <- constMCl (asks @HomeEnv (.espresense)) -< ()
  case mcfg of
    Nothing -> returnA -< ()
    Just _ -> do
      mdelta <- hoistClSF withESPConfig espresenseDeltaS -< tick.tickESP
      void $ mapMaybe (arrMCl $ display Debug . T.show) -< mdelta
      snapshot <- hoistClSF withESPConfig aggregateESPresenseDeltaS -< mdelta
      -- The heartbeat ticks twice a second, so reporting the switch snapshot
      -- and the unlock feedback on every tick repeats unchanged state tens of
      -- thousands of times a day. Report them when they actually change.
      switchesChanged <- changesS -< tick.tickMqttSnapshot
      void $ mapMaybe (arrMCl $ display Debug . ("Mqtt Snapshot: " <>) . T.show) -< switchesChanged
      void $ mapMaybe (arrMCl $ display Debug . T.show) -< snapshot <$ mdelta
      cfg <- constMCl (asks @HomeEnv (.unlock)) -< ()
      case cfg of
        Nothing -> returnA -< ()
        Just {} -> do
          -- FIXME: too dirty!
          (fb, result) <- hoistClSF withUnlockConfig (unlockFeedbackS roomTimeout) -< (tick.tickMqttSnapshot, snapshot)
          feedbackChanged <- changesS -< fb
          void $ mapMaybe (arrMCl $ display Debug . ("ESP feedback: " <>) . T.show) -< feedbackChanged
          void $ mapMaybe (arrMCl $ display Debug . ("ESPUnlock: " <>) . T.show) -< result
          void $ mapMaybe (hoistClSF withSesameConfig $ hoistClSF withUnlockConfig $ arrMCl handleUnlockEvent) -< result

publishSwitches :: (Mqtt :> es) => UTCTime -> [ScheduledSwitchEvent] -> Eff es UTCTime
publishSwitches now [] = pure now
publishSwitches _ events = do
  publishScheduledSwitchEvents events
  unsafeEff_ getCurrentTime

withSesameConfig ::
  (Reader HomeEnv :> es) =>
  Eff (Reader SesameEnv : es) c -> Eff es c
withSesameConfig action = do
  cfg <- asks @HomeEnv (.sesame)
  case cfg of
    Nothing -> error "SesameConfig not found in environment"
    Just sesameCfg -> runReader sesameCfg action

withUnlockConfig ::
  (Reader HomeEnv :> es) =>
  Eff (Reader UnlockConfig : es) c -> Eff es c
withUnlockConfig action = do
  cfg <- asks @HomeEnv (.unlock)
  case cfg of
    Nothing -> error "UnlockConfig not found in environment"
    Just unlockCfg -> runReader unlockCfg action

mainLoop ::
  ( Reader HomeEnv :> es
  , Mqtt :> es
  , Console :> es
  , Concurrent :> es
  , IOE :> es
  ) =>
  Duration ->
  [MqttScheduledSwitch] ->
  Rhine (Eff es) (AppClock es) () ()
mainLoop roomTimeout switches =
  processMqtt @@ EffMqttClock >-- appBuffer --> processHeartbeat roomTimeout switches @@ ioClock waitClock

display :: (Reader HomeEnv :> es, Console :> es) => LogLevel -> T.Text -> Eff es ()
display level a = do
  minLevel <- asks @HomeEnv (.logLevel)
  if level >= minLevel
    then do
      now <- unsafeEff_ getZonedTime
      let timestamp = formatTime defaultTimeLocale "[%Y-%m-%d %H:%M:%S %Z] " now
      Console.putStrLn . TE.encodeUtf8 . (T.pack timestamp <>) $ a
    else pure ()

application ::
  ( Concurrent :> es
  , Reader HomeEnv :> es
  , Console :> es
  , IOE :> es
  , Mqtt :> es
  , Wreq :> es
  ) =>
  Eff es ()
application = do
  unlock <- asks @HomeEnv (.unlock)
  roomTimeout <- case unlock of
    Nothing -> pure $ seconds 0
    Just cfg -> do
      esp <- asks @HomeEnv (.espresense)
      case esp >>= (HM.lookup cfg.room . (.rooms)) of
        Nothing -> liftIO $ throwIO $ userError $ "Unknown unlock room: " <> T.unpack cfg.room
        Just room -> pure room.timeout
  initializeESPresense
  switches <- asks @HomeEnv (foldMap (.scheduled_switches) . (.mqttDevices))
  flow (mainLoop roomTimeout switches) `concurrently_` reportMackerelMetrics

{- | Attempts spent on one metric batch before it is dropped.

The reporter used to retry a single batch forever. During a network outage
that pins the thread on a stale batch while fresh metrics keep arriving, so the
queue grows without bound and every attempt pays for a connection and writes
two log lines. Dropping the batch costs a gap in a graph that the outage would
have left anyway.
-}
mackerelMaxAttempts :: Int
mackerelMaxAttempts = 3

{- | After the first failure of an outage, log only every n-th consecutive
failed batch. An outage would otherwise write a line for every batch for as
long as it lasts.
-}
mackerelFailureLogEvery :: Int
mackerelFailureLogEvery = 20

{- | Post one batch, retrying a few times with jittered backoff. Returns the
reason for the last failure if the batch could not be delivered at all.
-}
postMackerelBatch ::
  (Concurrent :> es, Wreq :> es) =>
  MackerelConfig ->
  W.Options ->
  String ->
  [MackerelMetrics] ->
  Eff es (Maybe T.Text)
postMackerelBatch cfg opts url metrics = go mackerelMaxAttempts 500
  where
    go !attemptsLeft !backoff =
      E.tryAny (W.postWith opts url $ A.encode metrics) >>= \case
        Right {} -> pure Nothing
        Left exc
          | attemptsLeft <= 1 -> pure $ Just $ renderMackerelError cfg exc
          | otherwise -> do
              wait <- unsafeEff_ $ randomRIO (backoff `div` 2, backoff)
              threadDelay $ wait * 1000
              go (attemptsLeft - 1) (min 4_000 $ backoff * 2)

reportMackerelMetrics ::
  ( Concurrent :> es
  , Wreq :> es
  , Reader HomeEnv :> es
  , Console :> es
  , IOE :> es
  ) =>
  Eff es ()
reportMackerelMetrics = do
  cfg <- asks @HomeEnv (.mackerel)
  forM_ cfg \mackerel -> do
    -- Built once: see 'mackerelOptions' for why a per-request manager is
    -- ruinously expensive on this hardware.
    opts <- liftIO $ mackerelOptions mackerel
    queue <- asks @HomeEnv (.mackerelMetricsQueue)
    let url = mackerelUrl mackerel
        interval = round $ 1e6 * (mackerelInterval mackerel).seconds
        reportLoop !failures = do
          threadDelay interval
          metrics <- atomically $ flushTQueue queue
          if null metrics
            then reportLoop failures
            else
              postMackerelBatch mackerel opts url metrics >>= \case
                Nothing -> do
                  M.when (failures > 0) $
                    display Error $
                      "Mackerel reporting recovered after " <> T.show failures <> " failed batches."
                  display Debug $
                    "Successfully reported " <> T.show (length metrics) <> " metrics to Mackerel."
                  reportLoop 0
                Just reason -> do
                  M.when (failures `mod` mackerelFailureLogEvery == 0) $
                    display Error $
                      "Failed to report "
                        <> T.show (length metrics)
                        <> " metrics to Mackerel, dropping the batch (consecutive failures: "
                        <> T.show (failures + 1)
                        <> "): "
                        <> reason
                  reportLoop (failures + 1)
    reportLoop (0 :: Int)

initializeESPresense :: (Mqtt :> es, Reader HomeEnv :> es) => Eff es ()
initializeESPresense = do
  cfg <- asks @HomeEnv (.espresense)
  forM_ cfg $ \espCfg ->
    initialiseRooms espCfg.devices espCfg.sensors

defaultMainWith :: Config -> IO ()
defaultMainWith config = do
  forM_ config.unlock $ \cfg ->
    either (throwIO . userError . T.unpack) pure (validateUnlockSensors config.espresense cfg)
  let topics =
        foldMap espresenseTopicFilters config.espresense
          <> foldMap sesameTopicFilters config.sesame
          <> foldMap mqttTopicFilters config.mqtt
      scheduledTopics = map (fromTopic . (.topic)) $ foldMap (.scheduled_switches) config.mqtt
      needsMqtt = not (null topics) || maybe False (not . null . mqttRelayTopics) config.switchbot
  mqttCfg <-
    if not needsMqtt
      then pure Nothing
      else do
        brokerHost <- maybe (throwIO $ userError "host is required when MQTT is enabled") pure config.host
        pure $
          Just
            MqttClockConfig
              { host = T.unpack brokerHost
              , port = fromMaybe 1883 config.port
              , user = config.user
              , password = config.password
              , clientId = fromMaybe "" config.clientId
              , subscriptions =
                  [ Subscription
                      { topicFilter = topic
                      , retainHandling = SendOnSubscribe
                      , retainAsPublished = False
                      , noLocal = topic `notElem` scheduledTopics
                      , qos = QoS1
                      }
                  | topic <- topics
                  ]
              }
  -- Start BLE before waiting for the MQTT connection. The optional relay waits
  -- for this shared session only in its own delivery worker.
  session <- STM.newEmptyTMVarIO
  let sensors = forM_ config.switchbot $ \sc ->
        runEff $
          runConcurrent $
            runSwitchBot
              sc
              config.hometrics
              ( if null $ mqttRelayTopics sc
                  then Nothing
                  else Just $ \samples -> do
                    (mqtt, sess) <- liftIO $ STM.atomically $ STM.readTMVar session
                    runMqttWith mqtt sess $ publishSensorSamples sc samples
              )
              (liftIO . putStrLn . T.unpack)
              (\update -> if fromMaybe Info config.logLevel == Debug then liftIO $ print update else pure ())
      mqttApp = forM_ mqttCfg $ \cfg -> withMqttClient cfg $ \mqtt sess ->
        E.bracket_
          (STM.atomically $ STM.putTMVar session (mqtt, sess))
          (STM.atomically $ STM.takeTMVar session)
          $ do
            let sesame = fromSesameConfig <$> config.sesame
                espresense = config.espresense
                mackerel = config.mackerel
                unlock = config.unlock
                mqttDevices = config.mqtt
                logLevel = fromMaybe Info config.logLevel
            runEff $ runConsole $ runConcurrent $ do
              mackerelMetricsQueue <- newTQueueIO
              runReader HomeEnv {..} $ runWreq $ runMqttWith mqtt sess application
  let supervisedMqtt =
        E.handleAny
          (\err -> report err >> Thread.threadDelay 5000000 >> supervisedMqtt)
          mqttApp
  handleAny report $ Async.concurrently_ sensors $ if isJust config.switchbot then supervisedMqtt else mqttApp

report :: SomeException -> IO ()
report exc = do
  now <- getZonedTime
  putStrLn $ "[" <> formatTime defaultTimeLocale "%Y-%m-%d %H:%M:%S %Z" now <> "] ERR: An error occurred: " <> show exc

defaultMain :: IO ()
defaultMain = do
  CLIOpts {..} <- Opts.execParser cliOptsP
  config <- either (throwIO . userError . show) pure =<< decodeFileExact configCodec configFile
  defaultMainWith config
