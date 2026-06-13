
import Control.Concurrent
import Control.Concurrent.Async
import Control.Concurrent.STM
import Control.Applicative
import Control.Monad

import Data.IORef

import Data.Set (Set)
import qualified Data.Set as Set

msleep :: Int -> IO ()
msleep mills = threadDelay (mills * 1000)

data Input
  = Req Int
  | EndOfInput
  deriving (Eq, Show)

data Output
  = Resp Int
  deriving (Eq, Show)

-- 入力の Mock
genGetInput :: Int -> IO (IO Input)
genGetInput count = do
  ref <- newIORef 0
  return $ do
    i <- succ <$> readIORef ref
    if i <= count
      then writeIORef ref i >> return (Req i)
      else return EndOfInput

-- 入出力のセッションを実行する
sessionRunner
  :: (IO Input -> IO ())
  -> ((Output -> IO ()) -> IO ())
  -> IO ()
sessionRunner receiver sender = do
  getInput0 <- genGetInput 10
  done <- newEmptyMVar
  let getInput = do
        inp <- getInput0
        case inp of
          EndOfInput -> putMVar done ()  -- 入力の終わりのイベントをトリガーする
          Req {}     -> return ()
        return inp

  -- トランスポートからの入力を receiver に提供するスレッド
  r <- async $ receiver $ do
    msleep 10
    getInput

  -- トランスポートへの出力を   sender   に提供するスレッド
  s <- async $ sender $ \_out -> do
    return ()

  takeMVar done
  -- 入力が終わると非同期に終了してしまう
  cancel s  -- スレッドを止める. スレッドリークを防ぐ / タイムアプトしたいかもしれない
  cancel r

getApplication :: IO ( IO Input -> IO ()
                     , (Output -> IO ()) -> IO ()
                     , IO ())
getApplication = do
  pendings       <- newTVarIO Set.empty               :: IO (TVar (Set Int))
  results        <- newTQueueIO                       :: IO (TQueue Output)
  (eof, setEof)  <- do eofVar <- newEmptyTMVarIO      :: IO (TMVar ())
                       return (readTMVar eofVar, putTMVar eofVar ())

  let idispatch (Req n)     = do
        atomically (modifyTVar' pendings (Set.insert n))
        msleep ((n `rem` 5 + 1)  * 10)
        atomically (writeTQueue results (Resp n))
      idispatch  EndOfInput = atomically setEof
      runI inp = void $ forkIO (idispatch inp)

      receiver getInput = loop
        where loop = do
                inp <- getInput  -- トランスポートから入力を取り込む
                case inp of
                  Req {}     -> runI inp >> loop
                  EndOfInput -> runI inp

      runO out@(Resp n) = do
        print out
        atomically (modifyTVar' pendings (Set.delete n))
      -- sender の終了条件の判定
      done = do
        eof                                     -- 入力の終わりに到達 かつ
        guard . Set.null =<< readTVar pendings  -- 処理中のリクエストが無い
      sender send = loop
        where loop = do
                next <- atomically $
                        done *> return (return ())  -- 終了条件が成立するまではループを抜けない
                        <|>
                        do out <- readTQueue results
                           return (runO out >> send out >> loop)  -- トランスポートへ結果を出力
                next

  let printResult = atomically (readTVar pendings) >>= \p ->  putStrLn ("pendings: " ++ show (Set.toList p))
  return (receiver, sender, printResult)

example1 :: IO ()
example1 = do
  (receiver, sender, printResult) <- getApplication
  sessionRunner receiver sender
  printResult

example2 :: IO ()
example2 = do
  input  <- newTQueueIO  :: IO (TQueue Input)
  -- sessionRunner に渡すための境界スレッド用入力 IO action
  let breceiver getInput = loop
        where loop = do
                inp <- getInput
                case inp of
                  Req {}     -> atomically (writeTQueue input inp) >> loop
                  EndOfInput -> atomically (writeTQueue input inp)
  output <- newTQueueIO  :: IO (TQueue Output)
  -- sessionRunner に渡すための境界スレッド用出力 IO action
  let bsender send = loop
        where loop = do
                send =<< atomically (readTQueue output) :: IO ()
                loop
  asess <- async $ sessionRunner breceiver bsender

  (receiver, sender, printResult) <- getApplication

  arecv <- async $ receiver (atomically (readTQueue input))
  asend <- async $ sender (\out -> atomically (writeTQueue output out))

  wait asess
  wait arecv
  wait asend

  printResult
