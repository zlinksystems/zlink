// SPDX-License-Identifier: MPL-2.0
using System.IO;
using UnityEditor;
using UnityEditor.Build;
using UnityEditor.SceneManagement;
using UnityEngine;

public static class BuildScript
{
    const string ScenePath = "Assets/Scenes/Main.unity";
    static void MakeScene()
    {
        Directory.CreateDirectory("Assets/Scenes");
        var scene = EditorSceneManager.NewScene(NewSceneSetup.EmptyScene, NewSceneMode.Single);
        new GameObject("UdpDeviceTest").AddComponent<UdpDeviceTest>();
        var cam = new GameObject("Camera").AddComponent<Camera>(); cam.clearFlags = CameraClearFlags.SolidColor;
        EditorSceneManager.SaveScene(scene, ScenePath);
    }
    static void Common()
    {
        PlayerSettings.companyName = "zlink"; PlayerSettings.productName = "UdpDeviceTest";
        PlayerSettings.runInBackground = false;
    }
    public static void BuildAndroid()
    {
        MakeScene(); Common();
        PlayerSettings.SetApplicationIdentifier(NamedBuildTarget.Android, "com.zlink.udpdevtest");
        PlayerSettings.SetScriptingBackend(NamedBuildTarget.Android, ScriptingImplementation.IL2CPP);
        PlayerSettings.Android.targetArchitectures = AndroidArchitecture.ARM64;
        PlayerSettings.Android.forceInternetPermission = true; // raw UDP sockets need INTERNET; not auto-detected
        PlayerSettings.Android.minSdkVersion = AndroidSdkVersions.AndroidApiLevel26;
        PlayerSettings.SetManagedStrippingLevel(NamedBuildTarget.Android, ManagedStrippingLevel.Medium);
        EditorUserBuildSettings.buildAppBundle = false;
        EditorUserBuildSettings.androidBuildSystem = AndroidBuildSystem.Gradle;
        var r = BuildPipeline.BuildPlayer(new BuildPlayerOptions {
            scenes = new[] { ScenePath }, locationPathName = "Build/Android/UdpDeviceTest.apk",
            target = BuildTarget.Android, options = BuildOptions.None });
        EditorApplication.Exit(r.summary.result == UnityEditor.Build.Reporting.BuildResult.Succeeded ? 0 : 2);
    }
    public static void BuildWindows()
    {
        MakeScene(); Common();
        PlayerSettings.SetScriptingBackend(NamedBuildTarget.Standalone, ScriptingImplementation.IL2CPP);
        var r = BuildPipeline.BuildPlayer(new BuildPlayerOptions {
            scenes = new[] { ScenePath }, locationPathName = "Build/Win/UdpDeviceTest.exe",
            target = BuildTarget.StandaloneWindows64, options = BuildOptions.None });
        EditorApplication.Exit(r.summary.result == UnityEditor.Build.Reporting.BuildResult.Succeeded ? 0 : 2);
    }
}
