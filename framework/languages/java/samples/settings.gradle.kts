pluginManagement {
    // The plugin marker is only on the Gradle Plugin Portal; resolve the module from Central.
    val protobufPluginVersion = "0.9.4"
    resolutionStrategy {
        eachPlugin {
            if (requested.id.id == "com.google.protobuf") {
                useModule("com.google.protobuf:protobuf-gradle-plugin:$protobufPluginVersion")
            }
        }
    }
    plugins {
        id("com.google.protobuf") version protobufPluginVersion
    }
    repositories {
        mavenCentral()
        gradlePluginPortal()
    }
}

rootProject.name = "zlink-framework-java-samples"

apply(from = settingsDir.resolve("gradle/zlink-sample-dependencies.settings.gradle.kts"))

include(
    ":java:Bingo:Client",
    ":java:Bingo:Server:Api",
    ":java:Bingo:Server:Configuration",
    ":java:Bingo:Server:Matchmaking",
    ":java:Bingo:Server:Play",
    ":java:Bingo:Server:Session",
    ":java:Bingo:Shared",
    ":java:DeliveryDispatch:Client",
    ":java:DeliveryDispatch:Server:Configuration",
    ":java:DeliveryDispatch:Server:CourierSession",
    ":java:DeliveryDispatch:Server:CourierSpotNode",
    ":java:DeliveryDispatch:Server:CustomerGateway",
    ":java:DeliveryDispatch:Server:Dispatch",
    ":java:DeliveryDispatch:Server:Tracking",
    ":java:DeliveryDispatch:Shared",
    ":java:GameQuest:Client",
    ":java:GameQuest:Server:Configuration",
    ":java:GameQuest:Server:GameApi",
    ":java:GameQuest:Server:QuestMission",
    ":java:GameQuest:Shared",
    ":java:ShoppingMall:Client",
    ":java:ShoppingMall:Server:CommerceApi",
    ":java:ShoppingMall:Server:Configuration",
    ":java:ShoppingMall:Server:OrderWorkflow",
    ":java:ShoppingMall:Server:Shared",
    ":java:ShoppingMall:Shared",
    ":java:TicTacToe:Client",
    ":java:TicTacToe:Server",
    ":java:TicTacToe:Shared",
    ":java:SupportChat:Client",
    ":java:SupportChat:Server:Api",
    ":java:SupportChat:Server:Configuration",
    ":java:SupportChat:Server:Session",
    ":java:SupportChat:Server:Support",
    ":java:SupportChat:Shared",
    ":java:ZoneWorld:Client",
    ":java:ZoneWorld:Server",
    ":java:ZoneWorld:Shared",
    ":kotlin:Bingo:Client",
    ":kotlin:Bingo:Server:Api",
    ":kotlin:Bingo:Server:Configuration",
    ":kotlin:Bingo:Server:Matchmaking",
    ":kotlin:Bingo:Server:Play",
    ":kotlin:Bingo:Server:Session",
    ":kotlin:Bingo:Shared",
    ":kotlin:DeliveryDispatch:Client",
    ":kotlin:DeliveryDispatch:Server:Configuration",
    ":kotlin:DeliveryDispatch:Server:CourierSession",
    ":kotlin:DeliveryDispatch:Server:CourierSpotNode",
    ":kotlin:DeliveryDispatch:Server:CustomerGateway",
    ":kotlin:DeliveryDispatch:Server:Dispatch",
    ":kotlin:DeliveryDispatch:Server:Tracking",
    ":kotlin:DeliveryDispatch:Shared",
    ":kotlin:GameQuest:Client",
    ":kotlin:GameQuest:Server:Configuration",
    ":kotlin:GameQuest:Server:GameApi",
    ":kotlin:GameQuest:Server:QuestMission",
    ":kotlin:GameQuest:Shared",
    ":kotlin:ShoppingMall:Client",
    ":kotlin:ShoppingMall:Server:CommerceApi",
    ":kotlin:ShoppingMall:Server:Configuration",
    ":kotlin:ShoppingMall:Server:OrderWorkflow",
    ":kotlin:ShoppingMall:Shared",
    ":kotlin:TicTacToe:Client",
    ":kotlin:TicTacToe:Server",
    ":kotlin:TicTacToe:Shared",
    ":kotlin:SupportChat:Client",
    ":kotlin:SupportChat:Server:Api",
    ":kotlin:SupportChat:Server:Configuration",
    ":kotlin:SupportChat:Server:Session",
    ":kotlin:SupportChat:Server:Support",
    ":kotlin:SupportChat:Shared",
    ":kotlin:ZoneWorld:Client",
    ":kotlin:ZoneWorld:Server",
    ":kotlin:ZoneWorld:Shared",
)
