port module CookieDeliverySimulatorSelfCheck exposing (main)

{-| Scenario checks for CookieDeliverySimulator. Build with `elm make` and run under
node, see the README. No test package is needed.
-}

import CookieDeliverySimulator as C exposing (Credentials(..), Kind(..), RejectReason(..), SameSite(..), SetOutcome(..), WithheldReason(..))
import Json.Decode as D
import Json.Encode as E


port start : (() -> msg) -> Sub msg


port report : String -> Cmd msg


type Msg
    = Start


main : Program () () Msg
main =
    Platform.worker
        { init = \_ -> ( (), Cmd.none )
        , update = \Start model -> ( model, report (summarise results) )
        , subscriptions = \_ -> start (\_ -> Start)
        }


summarise : List ( String, Bool ) -> String
summarise checks =
    let
        failed =
            List.filter (not << Tuple.second) checks

        line ( name, ok ) =
            (if ok then
                "PASS "

             else
                "FAIL "
            )
                ++ name
    in
    String.join "\n" (List.map line checks)
        ++ "\n"
        ++ String.fromInt (List.length checks - List.length failed)
        ++ " passed, "
        ++ String.fromInt (List.length failed)
        ++ " failed"



-- HARNESS


now : Int
now =
    1767225600


url : String -> C.Url
url text =
    Result.withDefault { scheme = "https", host = "bad.invalid", portNumber = 443, path = "/" } (C.parseUrl text)


visit : String -> C.Context
visit target =
    { kind = TopNavigation
    , method = "GET"
    , url = url target
    , earlierHops = []
    , initiator = Nothing
    , page = Nothing
    , frames = []
    , credentials = Include
    , now = now
    }


from : String -> C.Context -> C.Context
from origin context =
    { context | initiator = Just (url origin) }


post : C.Context -> C.Context
post context =
    { context | method = "POST" }


later : Int -> C.Context -> C.Context
later seconds context =
    { context | now = context.now + seconds }


inPage : Kind -> String -> C.Context -> C.Context
inPage kind page context =
    { context | kind = kind, page = Just (url page) }


set : C.Config -> C.Context -> String -> C.Jar -> C.Jar
set config context header jar =
    Tuple.first (C.storeCookie config C.defaultSuffixes context "t" header jar)


reasons : C.Config -> C.Context -> String -> C.Jar -> List RejectReason
reasons config context header jar =
    case (Tuple.second (C.storeCookie config C.defaultSuffixes context "t" header jar)).outcome of
        Rejected refusals ->
            refusals

        _ ->
            []


kept : C.Config -> C.Context -> String -> Maybe C.Cookie
kept config context header =
    List.head (C.jarCookies (set config context header C.emptyJar))


sent : C.Config -> C.Context -> C.Jar -> String
sent config context jar =
    C.cookieHeader (Tuple.second (C.retrieve config C.defaultSuffixes context jar)).sent


why : C.Config -> C.Context -> C.Jar -> List WithheldReason
why config context jar =
    List.concatMap Tuple.second (Tuple.second (C.retrieve config C.defaultSuffixes context jar)).withheld


app : C.Context
app =
    visit "https://app.example.com/a/b"


jarOf : C.Config -> C.Context -> List String -> C.Jar
jarOf config context headers =
    List.foldl (set config context) C.emptyJar headers


scenario : String -> Result D.Error C.Scenario
scenario =
    D.decodeString C.scenarioDecoder


findingCodes : String -> List String
findingCodes text =
    case scenario text of
        Ok input ->
            List.concatMap (.findings >> List.map .code) (C.run input)

        Err _ ->
            [ "undecodable" ]


scenarioPasses : String -> Bool
scenarioPasses text =
    case scenario text of
        Ok input ->
            C.passes input (C.run input)

        Err _ ->
            False


refused : String -> Bool
refused text =
    case scenario text of
        Ok _ ->
            False

        Err _ ->
            True


chromiumSteps : String -> String
chromiumSteps steps =
    "{\"profiles\":[\"chromium\"],\"steps\":[" ++ steps ++ "]}"



-- CHECKS


results : List ( String, Bool )
results =
    List.concat [ parsing, dates, storing, sending, embedding, scenarios ]


parsing : List ( String, Bool )
parsing =
    [ ( "url drops userinfo, query and dot segments", C.parseUrl "HTTPS://u:p@App.Example.com:8443/a/./b/../c?x=1#y" == Ok { scheme = "https", host = "app.example.com", portNumber = 8443, path = "/a/c" } )
    , ( "url without path is /", (url "http://a.com?x=/y").path == "/" )
    , ( "ipv6 host and port", (url "http://[::1]:3000/x").portNumber == 3000 )
    , ( "registrable domain", C.registrableDomain C.defaultSuffixes "a.b.example.co.uk" == Just "example.co.uk" )
    , ( "shared hosting is a suffix", C.registrableDomain C.defaultSuffixes "me.github.io" == Just "me.github.io" )
    , ( "suffix itself has none", C.registrableDomain C.defaultSuffixes "github.io" == Nothing )
    , ( "wildcard rule", C.registrableDomain C.defaultSuffixes "a.b.c.ck" == Just "b.c.ck" )
    , ( "wildcard rule covers one label", C.registrableDomain C.defaultSuffixes "x.shop.foo.ck" == Just "shop.foo.ck" )
    , ( "exception rule", C.registrableDomain C.defaultSuffixes "a.www.ck" == Just "www.ck" )
    , ( "ip has no registrable domain", C.registrableDomain C.defaultSuffixes "10.0.0.1" == Nothing )
    , ( "path match needs a boundary", not (C.pathMatches "/apple" "/app") && C.pathMatches "/app/x" "/app" && C.pathMatches "/app/x" "/app/" )
    , ( "domain match needs a dot", not (C.domainMatches "badexample.com" "example.com") && not (C.domainMatches "1.10.0.0.1" "example") )
    ]


dates : List ( String, Bool )
dates =
    [ ( "imf date", C.parseCookieDate "Thu, 01 Jan 2026 00:00:00 GMT" == Just now )
    , ( "old netscape date", C.parseCookieDate "Thursday, 01-Jan-26 00:00:00 GMT" == Just now )
    , ( "asctime date", C.parseCookieDate "Thu Jan  1 00:00:00 2026" == Just now )
    , ( "epoch", C.parseCookieDate "Thu, 01 Jan 1970 00:00:00 GMT" == Just 0 )
    , ( "past 2038", C.parseCookieDate "Fri, 31 Dec 9999 23:59:59 GMT" == Just 253402300799 )
    , ( "iso date is unreadable", C.parseCookieDate "2026-01-01T00:00:00Z" == Nothing )
    , ( "impossible day", C.parseCookieDate "Mon, 30 Feb 2026 00:00:00 GMT" == Nothing )
    , ( "round trip", List.all (\n -> C.parseCookieDate (C.formatDate (n * 86400 * 37)) == Just (n * 86400 * 37)) (List.range 0 2000) )
    ]


storing : List ( String, Bool )
storing =
    let
        plain =
            visit "http://app.example.com/"

        has reason header =
            List.member reason (reasons C.chromium app header C.emptyJar)

        secureJar =
            jarOf C.chromium app [ "sid=1; Path=/; Secure; HttpOnly" ]

        script =
            { app | kind = ScriptAccess }

        expiry config context header =
            Maybe.andThen .expires (kept config context header)
    in
    [ ( "default path", Maybe.map .path (kept C.chromium app "a=1") == Just "/a" )
    , ( "leading dot in Domain", Maybe.map .domain (kept C.chromium app "a=1; Domain=.Example.com") == Just "example.com" )
    , ( "sibling domain refused", has (DomainMismatch "api.example.com" "app.example.com") "a=1; Domain=api.example.com" )
    , ( "public suffix refused", has (DomainIsPublicSuffix "com") "a=1; Domain=com" )
    , ( "public suffix equal to host is host-only", Maybe.map .hostOnly (kept C.chromium (visit "https://github.io/") "a=1; Domain=github.io") == Just True )
    , ( "none needs secure", has NoneWithoutSecure "a=1; SameSite=None" )
    , ( "none without secure kept in safari", kept C.safari app "a=1; SameSite=None" /= Nothing )
    , ( "host prefix lists all that is missing", has (PrefixRule "__Host-" [ "Secure", "no Domain attribute", "Path=/" ]) "__host-a=1; Domain=example.com" )
    , ( "host prefix accepted", kept C.chromium app "__Host-a=1; Secure; Path=/" /= Nothing )
    , ( "host http prefix needs HttpOnly", has (PrefixRule "__Host-Http-" [ "HttpOnly" ]) "__Host-Http-a=1; Secure; Path=/" )
    , ( "nameless prefix trick", has NamelessPrefix "=__Host-a=1; Secure; Path=/" )
    , ( "empty cookie", has EmptyCookie "; Path=/" )
    , ( "control character", has ControlCharacter "a=1\u{0007}" )
    , ( "4096 bytes fits", kept C.chromium app ("a=" ++ String.repeat 4095 "x") /= Nothing )
    , ( "size counts bytes", has (TooLarge 4099) ("a=" ++ String.repeat 2049 "é") )
    , ( "secure over http", reasons C.chromium plain "a=1; Secure" C.emptyJar == [ SecureOverHttp ] )
    , ( "secure on localhost", kept C.chromium (visit "http://localhost:3000/") "a=1; Secure" /= Nothing && kept C.safari (visit "http://localhost:3000/") "a=1; Secure" == Nothing )
    , ( "http cannot shadow secure", reasons C.chromium plain "sid=2; Path=/" secureJar == [ SecureCookieProtected ] )
    , ( "http cannot shadow from the parent domain", reasons C.chromium plain "sid=2; Path=/x; Domain=example.com" secureJar == [ SecureCookieProtected ] )
    , ( "script cannot touch HttpOnly", reasons C.chromium script "sid=; Path=/; Max-Age=0" secureJar == [ HttpOnlyProtected ] )
    , ( "script cannot set HttpOnly", reasons C.chromium script "a=1; HttpOnly" C.emptyJar == [ HttpOnlyFromScript ] )
    , ( "max-age beats expires", expiry C.chromium app "a=1; Max-Age=60; Expires=Thu, 01 Jan 1970 00:00:00 GMT" == Just (now + 60) )
    , ( "bad max-age falls back to expires", kept C.chromium app "a=1; Max-Age=6e1; Expires=Thu, 01 Jan 1970 00:00:00 GMT" == Nothing )
    , ( "lifetime cap", expiry C.chromium app "a=1; Max-Age=99999999999999999999" == Just (now + 400 * 86400) )
    , ( "safari script cap", expiry C.safari script "a=1; Max-Age=31536000" == Just (now + 7 * 86400) )
    , ( "overwrite keeps the creation time", List.map .created (C.jarCookies (set C.chromium (later 50 app) "a=2" (jarOf C.chromium app [ "a=1" ]))) == [ now ] )
    , ( "last attribute wins", Maybe.map .path (kept C.chromium app "a=1; Path=/x; Path=/y") == Just "/y" )
    , ( "eviction drops a batch, insecure first"
      , let
            jar =
                jarOf C.chromium app ("keep=1; Secure" :: List.map (\n -> "c" ++ String.fromInt n ++ "=1") (List.range 1 180))
        in
        List.length (C.jarCookies jar) == 150 && List.any (\c -> c.name == "keep") (C.jarCookies jar)
      )
    ]


sending : List ( String, Bool )
sending =
    let
        three =
            jarOf C.chromium app [ "s=1; Path=/; SameSite=Strict", "l=1; Path=/; SameSite=Lax", "n=1; Path=/; SameSite=None; Secure", "u=1; Path=/" ]

        cross =
            from "https://other.test/" app
    in
    [ ( "typed url sends all", sent C.chromium app three == "s=1; l=1; n=1; u=1" )
    , ( "cross-site link", sent C.chromium cross three == "l=1; n=1; u=1" )
    , ( "cross-site post in the grace period", sent C.chromium (later 120 (post cross)) three == "n=1; u=1" )
    , ( "cross-site post after it", sent C.chromium (later 121 (post cross)) three == "n=1" )
    , ( "unspecified is unrestricted in firefox", sent C.firefox (later 999 (post cross)) three == "n=1; u=1" )
    , ( "subdomains are same-site", sent C.chromium (post (from "https://www.example.com/" app)) three == "s=1; l=1; n=1; u=1" )
    , ( "scheme matters in chromium only", sent C.chromium (post (later 999 (from "http://www.example.com/" app))) three == "n=1" && sent C.safari (post (later 999 (from "http://www.example.com/" app))) three == "s=1; l=1; n=1; u=1" )
    , ( "github.io neighbours are cross-site", sent C.chromium (from "https://b.github.io/" (visit "https://a.github.io/")) (jarOf C.chromium (visit "https://a.github.io/") [ "s=1; SameSite=Strict" ]) == "" )
    , ( "order is longest path then age", sent C.chromium app (jarOf C.chromium app [ "a=1; Path=/", "b=1; Path=/a", "c=1; Path=/" ]) == "b=1; a=1; c=1" )
    , ( "nameless cookie", sent C.chromium app (jarOf C.chromium app [ "token" ]) == "token" )
    , ( "host-only stays on its host", why C.chromium (visit "https://api.example.com/") (jarOf C.chromium app [ "a=1; Path=/" ]) == [ OtherHost "app.example.com" ] )
    , ( "every reason is listed", why C.chromium (visit "http://app.example.com/") (jarOf C.chromium app [ "a=1; Secure" ]) == [ OtherPath "/a", NeedsHttps ] )
    , ( "redirect chain only when asked"
      , let
            chain =
                { app | earlierHops = [ url "https://other.test/" ], initiator = Just (url "https://app.example.com/") }

            config =
                C.chromium
        in
        sent config chain three == "s=1; l=1; n=1; u=1" && sent { config | considerRedirectChain = True } chain three == "l=1; n=1; u=1"
      )
    ]


embedding : List ( String, Bool )
embedding =
    let
        widget =
            visit "https://widget.test/w"

        embedded =
            inPage FrameNavigation "https://shop.example/" widget

        embeddedElsewhere =
            inPage FrameNavigation "https://news.example/" widget

        chips =
            "p=1; Path=/; Secure; SameSite=None; Partitioned"

        plain =
            "t=1; Path=/; Secure; SameSite=None"

        api =
            inPage Subresource "https://app.example.com/" (visit "https://api.example.com/")

        sandwich =
            { widget | kind = FrameNavigation, page = Just (url "https://widget.test/"), frames = [ url "https://shop.example/" ] }
    in
    [ ( "partitioned works in all three", List.all (\c -> sent c embedded (jarOf c embedded [ chips ]) == "p=1") [ C.chromium, C.firefox, C.safari ] )
    , ( "partitioned stays in its partition", sent C.chromium embeddedElsewhere (jarOf C.chromium embedded [ chips ]) == "" )
    , ( "partitioned is not first party", sent C.chromium widget (jarOf C.chromium embedded [ chips ]) == "" )
    , ( "partitioned needs secure", reasons C.chromium embedded "p=1; Partitioned" C.emptyJar |> List.member PartitionedWithoutSecure )
    , ( "third party cookie in chromium", sent C.chromium embeddedElsewhere (jarOf C.chromium embedded [ plain ]) == "t=1" )
    , ( "third party cookie blocked in safari", reasons C.safari embedded plain C.emptyJar == [ ThirdPartyRefused ] )
    , ( "third party cookie isolated in firefox", sent C.firefox embedded (jarOf C.firefox embedded [ plain ]) == "t=1" && sent C.firefox embeddedElsewhere (jarOf C.firefox embedded [ plain ]) == "" )
    , ( "first party login invisible in firefox embed", why C.firefox embedded (jarOf C.firefox widget [ plain ]) == [ UnpartitionedIsolated ] )
    , ( "lax cannot be set cross-site", reasons C.chromium embedded "a=1; SameSite=Lax" C.emptyJar == [ SetCrossSite Lax ] )
    , ( "cross-site ancestor breaks same-site", sent C.chromium sandwich (jarOf C.chromium widget [ "a=1; SameSite=Lax; Path=/" ]) == "" )
    , ( "fetch same-origin sends nothing to the api", sent C.chromium { api | credentials = SameOrigin } (jarOf C.chromium app [ "a=1; Domain=example.com; Path=/" ]) == "" )
    , ( "fetch include sends it", sent C.chromium api (jarOf C.chromium app [ "a=1; Domain=example.com; Path=/" ]) == "a=1" )
    , ( "fetch without credentials cannot store", reasons C.chromium { api | credentials = Omit } "a=1" C.emptyJar == [ NotCredentialed Omit ] )
    ]


scenarios : List ( String, Bool )
scenarios =
    let
        login =
            "{\"navigate\":\"https://app.example.com/login\",\"setCookie\":\"sid=1; Domain=example.com; Path=/; Secure\"}"

        logout header =
            chromiumSteps (login ++ ",{\"navigate\":\"https://app.example.com/logout\",\"setCookie\":" ++ E.encode 0 (E.list E.string header) ++ "}")

        roundTrip =
            case scenario (logout [ "sid=; Max-Age=0" ]) of
                Ok input ->
                    C.run input
                        |> List.concatMap (.jar >> C.jarCookies)
                        |> List.map (\live -> C.jarCookies (set C.chromium app (C.deletionHeader live) (jarOf C.chromium app [ "sid=1; Domain=example.com; Path=/; Secure" ])))

                Err _ ->
                    []
    in
    [ ( "missed deletion", findingCodes (logout [ "sid=; Path=/; Max-Age=0" ]) == [ "deletion-missed" ] )
    , ( "suggested deletion works", roundTrip == [ [] ] )
    , ( "deleting twice to be safe is fine", findingCodes (logout [ "sid=; Path=/; Max-Age=0", "sid=; Domain=example.com; Path=/; Max-Age=0" ]) == [] )
    , ( "rotation is fine", findingCodes (logout [ "sid=; Domain=example.com; Path=/; Max-Age=0", "sid=; Path=/old; Max-Age=0", "sid=2; Path=/; Secure" ]) == [] )
    , ( "rejected deletion", findingCodes (chromiumSteps "{\"navigate\":\"https://a.com/\",\"setCookie\":\"__Host-s=1; Secure; Path=/\"},{\"navigate\":\"https://a.com/\",\"setCookie\":\"__Host-s=; Max-Age=0\"}") == [ "deletion-rejected" ] )
    , ( "cookie tossing", findingCodes (chromiumSteps (login ++ ",{\"navigate\":\"https://evil.example.com/\",\"setCookie\":\"sid=2; Domain=example.com; Path=/app\"},{\"navigate\":\"https://app.example.com/app/x\"}")) == [ "cookie-tossing" ] )
    , ( "duplicate from the same host", findingCodes (chromiumSteps (login ++ ",{\"navigate\":\"https://app.example.com/x\",\"setCookie\":\"sid=2; Path=/\"},{\"navigate\":\"https://app.example.com/\"}")) == [ "duplicate-name" ] )
    , ( "joined header", findingCodes (chromiumSteps "{\"navigate\":\"https://a.com/\",\"setCookie\":\"a=1; Path=/, b=2; Path=/\"}") == [ "joined-set-cookie" ] )
    , ( "a normal Expires is not joined", findingCodes (chromiumSteps "{\"navigate\":\"https://a.com/\",\"setCookie\":\"a=1; Expires=Fri, 01 Jan 2027 00:00:00 GMT\"}") == [] )
    , ( "grace period is reported", findingCodes (chromiumSteps "{\"navigate\":\"https://a.com/\",\"setCookie\":\"a=1\"},{\"after\":\"1m\",\"navigate\":\"https://a.com/\",\"method\":\"POST\",\"from\":\"https://b.com/\"}") == [ "lax-post-grace" ] )
    , ( "303 turns a post into a get", scenarioPasses (chromiumSteps "{\"navigate\":\"https://a.com/\",\"setCookie\":\"a=1; SameSite=Lax\"},{\"navigate\":\"https://a.com/x\",\"method\":\"POST\",\"from\":\"https://b.com/\",\"expect\":{\"notSent\":\"a\"},\"redirects\":[{\"status\":303,\"url\":\"/y\",\"expect\":{\"sentExactly\":[\"a\"]}}]}") )
    , ( "307 keeps the post", scenarioPasses (chromiumSteps "{\"navigate\":\"https://a.com/\",\"setCookie\":\"a=1; SameSite=Lax\"},{\"navigate\":\"https://a.com/x\",\"method\":\"POST\",\"from\":\"https://b.com/\",\"redirects\":[{\"status\":307,\"url\":\"/y\",\"expect\":{\"notSent\":\"a\"}}]}") )
    , ( "cookies expire on the scenario clock", scenarioPasses (chromiumSteps "{\"navigate\":\"https://a.com/\",\"setCookie\":\"a=1; Max-Age=60\"},{\"after\":\"60s\",\"navigate\":\"https://a.com/\",\"expect\":{\"notSent\":\"a\",\"notStored\":\"a\"}}") )
    , ( "per browser expectation", scenarioPasses "{\"steps\":[{\"frame\":\"https://w.test/\",\"page\":\"https://a.com/\",\"setCookie\":\"a=1; Secure; SameSite=None\",\"expect\":{\"stored\":\"a\"},\"expectIn\":{\"safari\":{\"notStored\":\"a\"}}}]}" )
    , ( "a failed expectation fails", not (scenarioPasses (chromiumSteps "{\"navigate\":\"https://a.com/\",\"expect\":{\"sent\":\"a\"}}")) )
    , ( "reports never hold cookie values"
      , case scenario (chromiumSteps "{\"navigate\":\"https://a.com/x/y\",\"setCookie\":[\"a=hunter2; Path=/, b=hunter2\",\"c=1; Max-Age=5, d=hunter2\",\"e={;hunter2}\",\"=hunter2\",\"a=hunter2; Domain=com\"]},{\"navigate\":\"https://a.com/\",\"setCookie\":\"e=; Max-Age=0\",\"expect\":{\"notSent\":\"c\",\"sent\":\"e\"}}") of
            Ok input ->
                let
                    reports =
                        C.run input
                in
                not (String.contains "hunter2" (C.renderReport input reports ++ E.encode 0 (C.encodeReport input reports)))

            Err _ ->
                False
      )
    , ( "unknown field is refused", refused (chromiumSteps "{\"navigate\":\"https://a.com/\",\"expects\":{}}") )
    , ( "vacuous expectation is refused", refused (chromiumSteps "{\"navigate\":\"https://a.com/\",\"expect\":{\"notSent\":\"typo\"}}") )
    , ( "bad value does not fall back", refused (chromiumSteps "{\"navigate\":\"https://a.com/\",\"after\":\"soon\"}") )
    , ( "overrides apply to every profile", scenarioPasses "{\"config\":{\"thirdParty\":\"block\"},\"steps\":[{\"load\":\"https://w.test/\",\"page\":\"https://a.com/\",\"setCookie\":\"a=1; Secure; SameSite=None\",\"expect\":{\"notStored\":\"a\"}}]}" )
    ]
