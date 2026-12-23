port module CookieDeliverySimulatorCli exposing (main)

{-| Headless entry point. CookieDeliveryRunner.js sends one scenario through the
`scenario` port and gets one result back from `result`. Exit code 0 is a pass, 1 a
failed expectation or finding, 2 a scenario that could not be read.
-}

import CookieDeliverySimulator as Cookies
import Json.Decode as D
import Json.Encode as E


port scenario : (D.Value -> msg) -> Sub msg


port result : E.Value -> Cmd msg


type Msg
    = Received D.Value


main : Program () () Msg
main =
    Platform.worker
        { init = \_ -> ( (), Cmd.none )
        , update = \(Received value) model -> ( model, result (answer value) )
        , subscriptions = \_ -> scenario Received
        }


answer : D.Value -> E.Value
answer value =
    case D.decodeValue Cookies.scenarioDecoder value of
        Ok input ->
            let
                reports =
                    Cookies.run input
            in
            E.object
                [ ( "exitCode"
                  , E.int
                        (if Cookies.passes input reports then
                            0

                         else
                            1
                        )
                  )
                , ( "text", E.string (Cookies.renderReport input reports) )
                , ( "report", Cookies.encodeReport input reports )
                ]

        Err problem ->
            E.object
                [ ( "exitCode", E.int 2 )
                , ( "text", E.string (explain problem []) )
                , ( "report", E.null )
                ]


{-| Say where the mistake is without echoing the input, which holds cookie values.
-}
explain : D.Error -> List String -> String
explain problem path =
    case problem of
        D.Field name inner ->
            explain inner (("." ++ name) :: path)

        D.Index index inner ->
            explain inner (("[" ++ String.fromInt index ++ "]") :: path)

        D.OneOf options ->
            case List.reverse options of
                last :: _ ->
                    explain last path

                [] ->
                    explain (D.Failure "no accepted form" E.null) path

        D.Failure message _ ->
            "Bad scenario at $" ++ String.concat (List.reverse path) ++ ": " ++ message
