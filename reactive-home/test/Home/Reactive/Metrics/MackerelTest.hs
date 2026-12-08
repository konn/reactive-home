{-# LANGUAGE ImportQualifiedPost #-}
{-# LANGUAGE OverloadedStrings #-}

module Home.Reactive.Metrics.MackerelTest (test_renderMackerelError, test_mackerelInterval, test_mackerelOptions) where

import Control.Exception (toException)
import Control.Lens ((^.))
import Data.Text qualified as T
import Data.Text.Encoding qualified as TE
import Home.Reactive.Duration (seconds)
import Home.Reactive.Metrics.Mackerel
import Network.HTTP.Client qualified as HTTP
import Network.Wreq.Lens qualified as WL
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.HUnit (assertBool, assertFailure, testCase, (@?=))

-- | Not a real credential: a distinctive string so a leak is easy to spot.
secret :: T.Text
secret = "mackerel-test-api-key-0123456789"

config :: MackerelConfig
config = MackerelConfig {service = "Home", apiKey = secret, interval = Nothing}

-- | A request carrying the API key the way 'mackerelOptions' sets it.
keyedRequest :: IO HTTP.Request
keyedRequest = do
  req <- HTTP.parseRequest (mackerelUrl config)
  pure req {HTTP.requestHeaders = [("X-Api-Key", TE.encodeUtf8 secret)]}

test_renderMackerelError :: TestTree
test_renderMackerelError =
  testGroup
    "renderMackerelError"
    [ testCase "drops the request, so the API key never reaches the log" $ do
        req <- keyedRequest
        let rendered =
              renderMackerelError config $
                toException $
                  HTTP.HttpExceptionRequest req $
                    HTTP.ConnectionFailure $
                      toException $
                        userError "Network is unreachable"
        assertBool ("API key leaked: " <> T.unpack rendered) $
          not (secret `T.isInfixOf` rendered)
        assertBool ("request echoed: " <> T.unpack rendered) $
          not ("requestHeaders" `T.isInfixOf` rendered)
        assertBool ("reason lost: " <> T.unpack rendered) $
          "Network is unreachable" `T.isInfixOf` rendered
        assertBool ("not a single line: " <> T.unpack rendered) $
          not ("\n" `T.isInfixOf` rendered)
    , testCase "scrubs the key when the failure reason itself quotes it" $ do
        req <- keyedRequest
        let rendered =
              renderMackerelError config $
                toException $
                  HTTP.HttpExceptionRequest req $
                    HTTP.InvalidRequestHeader (TE.encodeUtf8 ("X-Api-Key: " <> secret))
        assertBool ("API key leaked: " <> T.unpack rendered) $
          not (secret `T.isInfixOf` rendered)
        assertBool ("redaction marker missing: " <> T.unpack rendered) $
          "<redacted>" `T.isInfixOf` rendered
    , testCase "reports a bad URL without the surrounding request" $
        renderMackerelError config (toException $ HTTP.InvalidUrlException "htp://nope" "Invalid scheme")
          @?= "invalid URL htp://nope: Invalid scheme"
    , testCase "falls back to the exception's own rendering" $ do
        let rendered = renderMackerelError config $ toException $ userError "queue closed"
        assertBool ("reason lost: " <> T.unpack rendered) $
          "queue closed" `T.isInfixOf` rendered
    , testCase "an empty configured key does not scrub everything" $ do
        let rendered =
              renderMackerelError config {apiKey = ""} $
                toException $
                  userError "queue closed"
        assertBool ("reason lost: " <> T.unpack rendered) $
          "queue closed" `T.isInfixOf` rendered
    ]

test_mackerelInterval :: TestTree
test_mackerelInterval =
  testGroup
    "mackerelInterval"
    [ testCase "defaults to the Mackerel storage resolution, not the heartbeat rate" $
        mackerelInterval config @?= defaultMackerelInterval
    , testCase "defaults to 30 seconds" $
        defaultMackerelInterval @?= seconds 30
    , testCase "an explicit interval wins" $
        mackerelInterval config {interval = Just (seconds 5)} @?= seconds 5
    , testCase "a zero interval is clamped, so the reporter cannot spin" $
        mackerelInterval config {interval = Just (seconds 0)} @?= seconds 1
    , testCase "a negative interval is clamped too" $
        mackerelInterval config {interval = Just (seconds (-10))} @?= seconds 1
    ]

test_mackerelOptions :: TestTree
test_mackerelOptions =
  testGroup
    "mackerelOptions"
    [ testCase "carries a shared manager, so no post builds one of its own" $ do
        opts <- mackerelOptions config
        -- A 'Left' here means wreq creates a fresh manager, and with it a fresh
        -- system certificate store, for every single post.
        case opts ^. WL.manager of
          Right {} -> pure ()
          Left {} -> assertFailure "mackerelOptions left the manager unset"
    , testCase "sends the API key and a JSON content type" $ do
        opts <- mackerelOptions config
        let headers = opts ^. WL.headers
        lookup "X-Api-Key" headers @?= Just (TE.encodeUtf8 secret)
        lookup "Content-Type" headers @?= Just "application/json"
    ]
