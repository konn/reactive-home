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

module Home.Reactive.Metrics.Mackerel (
  MackerelConfig (..),
  defaultMackerelInterval,
  mackerelInterval,
  postMackerelS,
  postMackerel,
  mackerelUrl,
  mackerelOptions,
  renderMackerelError,
  ToMackerelMetrics (..),
  MackerelMetrics (..),
) where

import Control.Exception (SomeException, displayException, fromException)
import Control.Exception.Safe (tryAny)
import Control.Lens ((&), (.~))
import Data.Aeson (ToJSON)
import Data.Aeson qualified as A
import Data.DList qualified as DL
import Data.Functor (void)
import Data.Generics.Labels ()
import Data.Text qualified as T
import Data.Text.Encoding qualified as TE
import Data.Time.Clock.POSIX (utcTimeToPOSIXSeconds)
import Effectful
import Effectful.Concurrent (Concurrent, forkIO)
import Effectful.Console.ByteString (Console)
import Effectful.Console.ByteString qualified as Eff
import Effectful.Reader.Static (Reader, ask)
import Effectful.Wreq (Wreq, postWith)
import Effectful.Wreq qualified as W
import FRP.Rhine
import GHC.Generics (Generic)
import Home.Reactive.Duration (Duration, seconds)
import Network.HTTP.Client (HttpException (..))
import Network.HTTP.Client.TLS (getGlobalManager)
import Toml (HasCodec, HasItemCodec, TomlTable (..))

data MackerelConfig = MackerelConfig
  { service :: !T.Text
  , apiKey :: !T.Text
  , interval :: !(Maybe Duration)
  {- ^ How often a batch of queued metrics is posted. Defaults to
  'defaultMackerelInterval'.
  -}
  }
  deriving (Show, Eq, Ord, Generic)
  deriving (HasItemCodec, HasCodec) via TomlTable MackerelConfig

{- | Default posting interval.

Mackerel stores service metrics at one-minute resolution, so posting more
often than that buys no detail — it only repeats the HTTP round trip. The
reporter used to post every 1.5 seconds, forty times per stored data point.
-}
defaultMackerelInterval :: Duration
defaultMackerelInterval = seconds 30

{- | The configured posting interval, or 'defaultMackerelInterval'.

Clamped to at least 'minimumMackerelInterval'. The duration codec accepts zero,
and a zero delay between passes would turn the reporter into a spin loop on the
very hardware this interval exists to spare.
-}
mackerelInterval :: MackerelConfig -> Duration
mackerelInterval cfg =
  case cfg.interval of
    Nothing -> defaultMackerelInterval
    Just configured -> max minimumMackerelInterval configured

-- | Floor for 'mackerelInterval'.
minimumMackerelInterval :: Duration
minimumMackerelInterval = seconds 1

postMackerelS ::
  ( Wreq :> es
  , Reader MackerelConfig :> es
  , Concurrent :> es
  , IOE :> es
  , ToMackerelMetrics a
  , Console :> es
  ) =>
  ClSF (Eff es) cl a ()
postMackerelS = proc stt -> do
  cfg <- constMCl (ask @MackerelConfig) -< ()
  arrMCl (uncurry postMackerel) -< (cfg, stt)

data MackerelMetrics = MackerelEntry
  { name :: !T.Text
  , time :: !UTCTime
  , value :: !A.Value
  }
  deriving (Show, Eq, Ord, Generic)

instance ToJSON MackerelMetrics where
  toJSON (MackerelEntry {..}) =
    A.object
      [ "name" A..= name
      , "time" A..= floor @_ @Int (utcTimeToPOSIXSeconds time)
      , "value" A..= value
      ]

instance ToMackerelMetrics MackerelMetrics where
  toMetrics = pure

class ToMackerelMetrics a where
  toMetrics :: a -> [MackerelMetrics]

instance (ToMackerelMetrics a) => ToMackerelMetrics (Maybe a) where
  toMetrics = maybe [] toMetrics

instance (ToMackerelMetrics a) => ToMackerelMetrics [a] where
  toMetrics = DL.toList . foldMap (DL.fromList . toMetrics)

postMackerel ::
  ( Concurrent :> es
  , Wreq :> es
  , IOE :> es
  , ToMackerelMetrics s
  , Console :> es
  ) =>
  MackerelConfig -> s -> Eff es ()
postMackerel cfg s = do
  let metrics = toMetrics s
  case metrics of
    [] -> pure ()
    _ -> do
      opts <- liftIO $ mackerelOptions cfg
      void $ forkIO $ tryAnyReport cfg $ postWith opts (mackerelUrl cfg) $ A.encode metrics

tryAnyReport :: (Console :> es) => MackerelConfig -> Eff es a -> Eff es ()
tryAnyReport cfg act = do
  tryAny act >>= \case
    Left err -> Eff.putStrLn $ TE.encodeUtf8 $ "Failed to post to Mackerel: " <> renderMackerelError cfg err
    Right _ -> pure ()

-- | The service metrics endpoint for the configured service.
mackerelUrl :: MackerelConfig -> String
mackerelUrl cfg = "https://api.mackerelio.com/api/v0/services/" <> T.unpack cfg.service <> "/tsdb"

{- | Request options carrying the API key and the process-wide TLS manager.

Reusing one manager matters more than it looks. @wreq@'s 'W.defaults' leaves
the manager unset, so every request builds a fresh one, and because
'Network.HTTP.Client.TLS.tlsManagerSettings' carries no connection context,
each new connection re-reads and re-parses the whole system certificate store
before the TLS handshake. Posting metrics every few seconds from a Raspberry
Pi that way costs more CPU than the rest of the application put together.
'getGlobalManager' shares one manager, and with it one certificate store and a
pool of keep-alive connections, for the lifetime of the process.
-}
mackerelOptions :: MackerelConfig -> IO W.Options
mackerelOptions cfg = do
  manager <- getGlobalManager
  pure $
    W.defaults
      & W.manager .~ Right manager
      & W.header "X-Api-Key" .~ [TE.encodeUtf8 cfg.apiKey]
      & W.header "Content-Type" .~ ["application/json"]

{- | Render a failed Mackerel post in one line, without the request.

'show' on an 'HttpException' prints the whole 'Network.HTTP.Client.Request',
including its headers — which carry the API key — over some thirty lines. That
is both a secret leak into the system log and, at this call frequency, the bulk
of the log volume. Only the failure reason is kept, and the key is scrubbed
from it in case a transport error quotes a header back at us.
-}
renderMackerelError :: MackerelConfig -> SomeException -> T.Text
renderMackerelError cfg exc = redact $ case fromException exc of
  Just (HttpExceptionRequest _ content) -> T.pack (show content)
  Just (InvalidUrlException url reason) -> "invalid URL " <> T.pack url <> ": " <> T.pack reason
  Nothing -> T.pack (displayException exc)
  where
    redact
      | T.null cfg.apiKey = id
      | otherwise = T.replace cfg.apiKey "<redacted>"
