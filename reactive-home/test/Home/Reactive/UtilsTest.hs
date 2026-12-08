{-# LANGUAGE GADTs #-}
{-# LANGUAGE TypeFamilies #-}

module Home.Reactive.UtilsTest (test_changesS) where

import Control.Monad.Trans.Reader (runReaderT)
import Data.Time (UTCTime, addUTCTime)
import Effectful (Eff, runPureEff)
import FRP.Rhine (ClSF, Clock (..), Result (..), TimeInfo (..), stepAutomaton)
import Home.Reactive.Utils (changesS)
import Test.Tasty (TestTree, testGroup)
import Test.Tasty.HUnit (testCase, (@?=))

data TestClock = TestClock

instance Clock (Eff es) TestClock where
  type Time TestClock = UTCTime
  type Tag TestClock = ()

  initClock TestClock =
    error "TestClock is stepped manually in changesS tests"

test_changesS :: TestTree
test_changesS =
  testGroup
    "changesS"
    [ testCase "no ticks produce no output" $
        runChanges ([] :: [Int]) @?= []
    , testCase "the first tick always passes through" $
        runChanges [7 :: Int] @?= [Just 7]
    , testCase "a repeated value is suppressed" $
        runChanges [1, 1, 1 :: Int] @?= [Just 1, Nothing, Nothing]
    , testCase "every change passes through" $
        runChanges [1, 2, 3 :: Int] @?= [Just 1, Just 2, Just 3]
    , testCase "a value returning after a change passes through again" $
        runChanges [1, 2, 1, 1 :: Int] @?= [Just 1, Just 2, Just 1, Nothing]
    , testCase "only the previous tick is remembered, not the whole history" $
        runChanges [1, 1, 2, 2, 1 :: Int] @?= [Just 1, Nothing, Just 2, Nothing, Just 1]
    ]

runChanges :: (Eq a) => [a] -> [Maybe a]
runChanges inputs =
  runPureEff $ runSignal changesS [(fromIntegral at, input) | (at, input) <- zip [0 :: Int ..] inputs]

runSignal :: ClSF (Eff es) TestClock a b -> [(Double, a)] -> Eff es [b]
runSignal initial = go initial Nothing
  where
    go _ _ [] = pure []
    go signal previous ((at, input) : rest) = do
      let timeInfo =
            TimeInfo
              { sinceLast = maybe 0 (at -) previous
              , sinceInit = at
              , absolute = addUTCTime (realToFrac at) baseTime
              , tag = ()
              }
      Result signal' output <- runReaderT (stepAutomaton signal input) timeInfo
      (output :) <$> go signal' (Just at) rest

baseTime :: UTCTime
baseTime = read "2026-12-08 00:00:00 UTC"
