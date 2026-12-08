using System; using System.Reflection; using System.Threading;
public static class P { public static void Main(){
  var t = new UdpDeviceTest(); var T = typeof(UdpDeviceTest); var f = BindingFlags.NonPublic|BindingFlags.Instance;
  T.GetMethod("Start", f).Invoke(t,null); var upd = T.GetMethod("Update", f);
  var sw = System.Diagnostics.Stopwatch.StartNew();
  while (sw.Elapsed.TotalSeconds < 14) { upd.Invoke(t,null); Thread.Sleep(16); }
  T.GetMethod("OnApplicationQuit", f).Invoke(t,null); } }
