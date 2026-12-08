namespace UnityEngine { public class MonoBehaviour {} public static class Debug { public static void Log(object o){System.Console.WriteLine(o);} }
 public static class Application { public static string persistentDataPath="."; public static int targetFrameRate; public static object platform; public static void Quit(){} }
 public static class Screen { public static int sleepTimeout; }
 public static class SleepTimeout { public const int NeverSleep = -1; } }
