module CookieDeliverySimulator exposing
    ( Config
    , Context
    , Cookie
    , Credentials(..)
    , Expectation
    , Finding
    , HopReport
    , Jar
    , Kind(..)
    , PartitionKey
    , ProfileReport
    , RejectReason(..)
    , Retrieval
    , SameSite(..)
    , Scenario
    , Sent
    , SetOutcome(..)
    , SetResult
    , Severity(..)
    , Suffixes
    , ThirdPartyPolicy(..)
    , UnspecifiedSameSite(..)
    , Url
    , WithheldReason(..)
    , chromium
    , cookieHeader
    , defaultSuffixes
    , deletionHeader
    , domainMatches
    , emptyJar
    , encodeReport
    , firefox
    , formatDate
    , isSameSiteRequest
    , jarCookies
    , parseCookieDate
    , parseSuffixes
    , parseUrl
    , passes
    , pathMatches
    , profileByName
    , publicSuffix
    , registrableDomain
    , rejectText
    , renderReport
    , retrieve
    , run
    , safari
    , scenarioDecoder
    , storeCookie
    , withheldText
    )

{-| A deterministic browser cookie jar that explains itself.

Feed it a sequence of navigations, frame loads, fetches and document.cookie
accesses. For every request it reports which cookies were attached, which were
held back and why. For every Set-Cookie line it reports whether the browser kept
it and why not. It follows the storage and retrieval model of RFC 6265bis plus
the Partitioned attribute, with the known browser differences as configuration.

Pure Elm, no IO and no clock. Time only moves when a step says so, which makes
every result repeatable. Cookie values never appear in a report.

-}

import Dict exposing (Dict)
import Json.Decode as D exposing (Decoder)
import Json.Encode as E
import Set exposing (Set)



-- CONFIGURATION


{-| How a cookie with no SameSite attribute is treated.
-}
type UnspecifiedSameSite
    = LaxByDefault
    | NoneByDefault


{-| What happens to a cookie in a third party context when it was not set with
Partitioned. `ThirdPartyIsolated` keeps it, in a jar keyed by the top level site.
-}
type ThirdPartyPolicy
    = ThirdPartyAllowed
    | ThirdPartyBlocked
    | ThirdPartyIsolated


type alias Config =
    { profile : String
    , unspecifiedSameSite : UnspecifiedSameSite
    , laxPostGraceSeconds : Int
    , schemefulSameSite : Bool
    , noneRequiresSecure : Bool
    , thirdParty : ThirdPartyPolicy
    , partitionedSupported : Bool
    , httpPrefixesSupported : Bool
    , trustLocalhost : Bool
    , considerRedirectChain : Bool
    , maxAgeSeconds : Int
    , scriptMaxAgeSeconds : Maybe Int
    , maxCookiesPerSite : Int
    , evictDownTo : Int
    , maxHeaderBytes : Int
    }


chromium : Config
chromium =
    { profile = "chromium"
    , unspecifiedSameSite = LaxByDefault
    , laxPostGraceSeconds = 120
    , schemefulSameSite = True
    , noneRequiresSecure = True
    , thirdParty = ThirdPartyAllowed
    , partitionedSupported = True
    , httpPrefixesSupported = True
    , trustLocalhost = True
    , considerRedirectChain = False
    , maxAgeSeconds = 400 * 86400
    , scriptMaxAgeSeconds = Nothing
    , maxCookiesPerSite = 180
    , evictDownTo = 150
    , maxHeaderBytes = 8192
    }


firefox : Config
firefox =
    { chromium
        | profile = "firefox"
        , unspecifiedSameSite = NoneByDefault
        , schemefulSameSite = False
        , thirdParty = ThirdPartyIsolated
        , httpPrefixesSupported = False
    }


safari : Config
safari =
    { chromium
        | profile = "safari"
        , unspecifiedSameSite = NoneByDefault
        , schemefulSameSite = False
        , noneRequiresSecure = False
        , thirdParty = ThirdPartyBlocked
        , httpPrefixesSupported = False
        , trustLocalhost = False
        , scriptMaxAgeSeconds = Just (7 * 86400)
    }


profileByName : String -> Maybe Config
profileByName name =
    List.head (List.filter (\c -> c.profile == name) [ chromium, firefox, safari ])



-- PUBLIC SUFFIXES


type alias Suffixes =
    { exact : Set String
    , wildcard : Set String
    , exception : Set String
    }


{-| Parse rules in Public Suffix List syntax, one per line. Comments, blank lines,
`*.` wildcards and `!` exceptions are understood, so the whole published list can
be passed in as is.
-}
parseSuffixes : String -> Suffixes
parseSuffixes text =
    let
        add line acc =
            case String.words line of
                rule :: _ ->
                    if String.startsWith "//" rule then
                        acc

                    else if String.startsWith "!" rule then
                        { acc | exception = Set.insert (clean (String.dropLeft 1 rule)) acc.exception }

                    else if String.startsWith "*." rule then
                        { acc | wildcard = Set.insert (clean (String.dropLeft 2 rule)) acc.wildcard }

                    else if clean rule == "" then
                        acc

                    else
                        { acc | exact = Set.insert (clean rule) acc.exact }

                [] ->
                    acc

        clean =
            String.toLower
    in
    List.foldl add { exact = Set.empty, wildcard = Set.empty, exception = Set.empty } (String.lines text)


mergeSuffixes : Suffixes -> Suffixes -> Suffixes
mergeSuffixes a b =
    { exact = Set.union a.exact b.exact
    , wildcard = Set.union a.wildcard b.wildcard
    , exception = Set.union a.exception b.exception
    }


{-| A short built in list: common two label country suffixes and the shared hosting
domains where a wrong answer hides a real bug. Single label suffixes such as com
need no entry, the last label is always a suffix. Anything else belongs in the
`publicSuffixes` field of the scenario.
-}
defaultSuffixes : Suffixes
defaultSuffixes =
    parseSuffixes """
co.uk
org.uk
ac.uk
gov.uk
me.uk
com.au
net.au
org.au
gov.au
co.nz
co.in
net.in
org.in
gov.in
ac.in
co.jp
ne.jp
or.jp
ac.jp
go.jp
com.br
com.mx
com.ar
com.co
com.cn
com.hk
com.sg
com.tw
com.tr
com.my
com.ph
com.vn
co.kr
co.id
co.th
co.za
co.il
co.ke
com.ng
com.pk
com.bd
com.ua
com.sa
com.eg
*.ck
!www.ck
github.io
gitlab.io
vercel.app
netlify.app
pages.dev
workers.dev
web.app
firebaseapp.com
herokuapp.com
onrender.com
fly.dev
deno.dev
ngrok.io
ngrok.app
ngrok-free.app
azurewebsites.net
azurestaticapps.net
cloudfront.net
s3.amazonaws.com
elasticbeanstalk.com
blogspot.com
myshopify.com
"""


{-| The public suffix of a host. Exceptions beat everything, then the longest rule
wins, then the last label.
-}
publicSuffix : Suffixes -> String -> String
publicSuffix suffixes host =
    let
        labels =
            String.split "." host

        tails =
            List.map (\n -> List.drop n labels) (List.range 0 (List.length labels - 1))

        join =
            String.join "."

        isException tail =
            Set.member (join tail) suffixes.exception

        isRule tail =
            Set.member (join tail) suffixes.exact
                || (List.length tail > 1 && Set.member (join (List.drop 1 tail)) suffixes.wildcard)
    in
    case List.filter isException tails of
        tail :: _ ->
            join (List.drop 1 tail)

        [] ->
            case List.filter isRule tails of
                tail :: _ ->
                    join tail

                [] ->
                    join (List.drop (List.length labels - 1) labels)


{-| Public suffix plus one label, or Nothing for IP addresses, single label hosts
and hosts that are themselves a public suffix.
-}
registrableDomain : Suffixes -> String -> Maybe String
registrableDomain suffixes host =
    if isIpAddress host then
        Nothing

    else
        let
            labels =
                String.split "." host

            keep =
                List.length (String.split "." (publicSuffix suffixes host)) + 1
        in
        if List.length labels < keep then
            Nothing

        else
            Just (String.join "." (List.drop (List.length labels - keep) labels))


siteHost : Suffixes -> String -> String
siteHost suffixes host =
    Maybe.withDefault host (registrableDomain suffixes host)


isIpAddress : String -> Bool
isIpAddress host =
    String.startsWith "[" host
        || (case List.map String.toInt (String.split "." host) of
                [ Just a, Just b, Just c, Just d ] ->
                    List.all (\n -> n >= 0 && n <= 255) [ a, b, c, d ]

                _ ->
                    False
           )



-- URLS


type alias Url =
    { scheme : String
    , host : String
    , portNumber : Int
    , path : String
    }


{-| Absolute http, https, ws and wss URLs. The query and fragment are dropped on
purpose: cookies never look at them and they often hold tokens.
-}
parseUrl : String -> Result String Url
parseUrl raw =
    case List.head (String.indexes "://" raw) of
        Nothing ->
            Err ("not an absolute URL: " ++ withoutQuery raw)

        Just at ->
            let
                scheme =
                    String.toLower (String.left at raw)

                ( authority, rest ) =
                    splitWhere (\c -> c == '/' || c == '?' || c == '#') (String.dropLeft (at + 3) raw)

                hostPort =
                    case List.reverse (String.indexes "@" authority) of
                        i :: _ ->
                            String.dropLeft (i + 1) authority

                        [] ->
                            authority

                ( host, portText ) =
                    if String.startsWith "[" hostPort then
                        case List.head (String.indexes "]" hostPort) of
                            Just i ->
                                ( String.left (i + 1) hostPort, String.dropLeft (i + 1) hostPort )

                            Nothing ->
                                ( "", "" )

                    else
                        splitWhere (\c -> c == ':') hostPort
            in
            case defaultPort scheme of
                Nothing ->
                    Err ("unsupported scheme in " ++ withoutQuery raw)

                Just fallback ->
                    if host == "" || String.any (\c -> c == ' ' || c == '%' || c == ',' || c == ';') host then
                        Err ("bad host in " ++ withoutQuery raw)

                    else if String.any (\c -> Char.toCode c > 127) host then
                        Err ("write the host in punycode (xn--...): " ++ host)

                    else
                        Result.map
                            (\number ->
                                { scheme = scheme
                                , host = String.toLower host
                                , portNumber = number
                                , path = normalisePath (withoutQuery rest)
                                }
                            )
                            (parsePort fallback portText)


defaultPort : String -> Maybe Int
defaultPort scheme =
    case scheme of
        "http" ->
            Just 80

        "ws" ->
            Just 80

        "https" ->
            Just 443

        "wss" ->
            Just 443

        _ ->
            Nothing


parsePort : Int -> String -> Result String Int
parsePort fallback text =
    if text == "" || text == ":" then
        Ok fallback

    else
        case String.toInt (String.dropLeft 1 text) of
            Just n ->
                if String.startsWith ":" text && n >= 0 && n <= 65535 then
                    Ok n

                else
                    Err ("bad port " ++ text)

            Nothing ->
                Err ("bad port " ++ text)


withoutQuery : String -> String
withoutQuery text =
    Tuple.first (splitWhere (\c -> c == '?' || c == '#') text)


{-| Resolve dot segments the way a browser does before it sends the request.
-}
normalisePath : String -> String
normalisePath path =
    let
        segments =
            List.drop 1 (String.split "/" path)

        walk remaining acc =
            case remaining of
                [] ->
                    List.reverse acc

                [ "." ] ->
                    walk [] ("" :: acc)

                [ ".." ] ->
                    walk [] ("" :: List.drop 1 acc)

                "." :: rest ->
                    walk rest acc

                ".." :: rest ->
                    walk rest (List.drop 1 acc)

                segment :: rest ->
                    walk rest (segment :: acc)
    in
    if String.startsWith "/" path then
        "/" ++ String.join "/" (walk segments [])

    else
        "/"


{-| Resolve a redirect Location. Absolute URLs, `//host/path` and `/path` are
supported. Path relative locations are refused so nobody has to guess.
-}
resolveLocation : Url -> String -> Result String Url
resolveLocation base location =
    if String.startsWith "//" location then
        parseUrl (base.scheme ++ ":" ++ location)

    else if String.startsWith "/" location then
        Ok { base | path = normalisePath (withoutQuery location) }

    else
        parseUrl location


urlText : Url -> String
urlText url =
    originText url ++ url.path


originText : Url -> String
originText url =
    url.scheme
        ++ "://"
        ++ url.host
        ++ (if defaultPort url.scheme == Just url.portNumber then
                ""

            else
                ":" ++ String.fromInt url.portNumber
           )


sameOrigin : Url -> Url -> Bool
sameOrigin a b =
    a.scheme == b.scheme && a.host == b.host && a.portNumber == b.portNumber


isSecureUrl : Config -> Url -> Bool
isSecureUrl config url =
    url.scheme == "https" || url.scheme == "wss" || (config.trustLocalhost && isLocalhost url.host)


isLocalhost : String -> Bool
isLocalhost host =
    host
        == "localhost"
        || String.endsWith ".localhost" host
        || host
        == "[::1]"
        || (isIpAddress host && String.startsWith "127." host)


{-| WebSocket schemes count as their HTTP twin when sites are compared.
-}
siteScheme : Url -> String
siteScheme url =
    if url.scheme == "https" || url.scheme == "wss" then
        "https"

    else
        "http"


sameSiteUrls : Config -> Suffixes -> Url -> Url -> Bool
sameSiteUrls config suffixes a b =
    siteHost suffixes a.host
        == siteHost suffixes b.host
        && (not config.schemefulSameSite || siteScheme a == siteScheme b)



-- REQUEST CONTEXT


{-| `ScriptAccess` is document.cookie. Everything else is an HTTP request.
-}
type Kind
    = TopNavigation
    | FrameNavigation
    | Subresource
    | ScriptAccess


type Credentials
    = Omit
    | SameOrigin
    | Include


{-| Where a request comes from.

  - `url` is the current hop and `earlierHops` the ones already redirected through
  - `initiator` is the document that started a navigation, Nothing for a typed URL
  - `page` is the top level document, for frames, subresources and scripts
  - `frames` are the frames between the page and the requesting document, outer first

-}
type alias Context =
    { kind : Kind
    , method : String
    , url : Url
    , earlierHops : List Url
    , initiator : Maybe Url
    , page : Maybe Url
    , frames : List Url
    , credentials : Credentials
    , now : Int
    }


embedders : Context -> List Url
embedders context =
    if context.kind == TopNavigation then
        []

    else
        maybeToList context.page ++ context.frames


{-| Is this request same-site in the SameSite sense? Every document above the
request and the initiator must share its site.
-}
isSameSiteRequest : Config -> Suffixes -> Context -> Bool
isSameSiteRequest config suffixes context =
    let
        targets =
            if config.considerRedirectChain then
                context.url :: context.earlierHops

            else
                [ context.url ]

        references =
            embedders context ++ maybeToList context.initiator
    in
    List.all (\target -> List.all (sameSiteUrls config suffixes target) references) targets


isThirdParty : Config -> Suffixes -> Context -> Bool
isThirdParty config suffixes context =
    not (List.all (sameSiteUrls config suffixes context.url) (embedders context))


{-| The key of a partitioned jar: the top level site, plus whether anything between
it and the request was cross site.
-}
type alias PartitionKey =
    { topLevelSite : String
    , crossSiteAncestor : Bool
    }


partitionKey : Config -> Suffixes -> Context -> PartitionKey
partitionKey config suffixes context =
    let
        top =
            Maybe.withDefault context.url (List.head (embedders context))
    in
    { topLevelSite = siteScheme top ++ "://" ++ siteHost suffixes top.host
    , crossSiteAncestor = isThirdParty config suffixes context
    }


{-| Fetch semantics: same-origin credentials stop for good once any hop leaves the
requesting origin.
-}
credentialsAllowed : Context -> Bool
credentialsAllowed context =
    case context.credentials of
        Include ->
            True

        Omit ->
            False

        SameOrigin ->
            case List.reverse (embedders context) of
                document :: _ ->
                    List.all (sameOrigin document) (context.url :: context.earlierHops)

                [] ->
                    True



-- COOKIES


type SameSite
    = Strict
    | Lax
    | NoRestriction
    | Unspecified


{-| `partition` says which jar holds the cookie, `partitioned` whether the server
asked for that. Isolating browsers partition without being asked.
-}
type alias Cookie =
    { name : String
    , value : String
    , domain : String
    , hostOnly : Bool
    , path : String
    , secure : Bool
    , httpOnly : Bool
    , sameSite : SameSite
    , partitioned : Bool
    , partition : Maybe PartitionKey
    , created : Int
    , order : Int
    , lastAccess : Int
    , expires : Maybe Int
    , setBy : String
    , setAt : String
    }


type alias LogEntry =
    { name : String
    , at : String
    , text : String
    }


type Jar
    = Jar
        { cookies : List Cookie
        , nextOrder : Int
        , log : List LogEntry
        }


emptyJar : Jar
emptyJar =
    Jar { cookies = [], nextOrder = 0, log = [] }


jarCookies : Jar -> List Cookie
jarCookies (Jar jar) =
    jar.cookies


lastLog : String -> Jar -> Maybe LogEntry
lastLog name (Jar jar) =
    List.head (List.filter (\entry -> entry.name == name) jar.log)


sameIdentity : Cookie -> Cookie -> Bool
sameIdentity a b =
    a.name == b.name && a.domain == b.domain && a.hostOnly == b.hostOnly && a.path == b.path && a.partition == b.partition


domainMatches : String -> String -> Bool
domainMatches host cookieDomain =
    host == cookieDomain || (String.endsWith ("." ++ cookieDomain) host && not (isIpAddress host))


coversHost : String -> Cookie -> Bool
coversHost host cookie =
    if cookie.hostOnly then
        host == cookie.domain

    else
        domainMatches host cookie.domain


pathMatches : String -> String -> Bool
pathMatches requestPath cookiePath =
    requestPath
        == cookiePath
        || (String.startsWith cookiePath requestPath
                && (String.endsWith "/" cookiePath
                        || String.startsWith "/" (String.dropLeft (String.length cookiePath) requestPath)
                   )
           )


defaultPath : String -> String
defaultPath requestPath =
    case List.reverse (String.indexes "/" requestPath) of
        last :: _ ->
            if last == 0 then
                "/"

            else
                String.left last requestPath

        [] ->
            "/"


isExpired : Int -> Cookie -> Bool
isExpired now cookie =
    case cookie.expires of
        Just at ->
            at <= now

        Nothing ->
            False


{-| Does the cookie's SameSite setting hold it back on cross-site requests?
-}
isSiteRestricted : Config -> SameSite -> Bool
isSiteRestricted config sameSite =
    case sameSite of
        Strict ->
            True

        Lax ->
            True

        NoRestriction ->
            False

        Unspecified ->
            config.unspecifiedSameSite == LaxByDefault



-- PARSING SET-COOKIE


type alias Attributes =
    { domain : Maybe String
    , path : Maybe String
    , maxAge : Maybe Int
    , expires : Maybe Int
    , secure : Bool
    , httpOnly : Bool
    , sameSite : SameSite
    , partitioned : Bool
    , joined : Bool
    , notes : List String
    }


type alias Parsed =
    { name : String
    , value : String
    , attributes : Attributes
    }


maxPairBytes : Int
maxPairBytes =
    4096


maxAttributeBytes : Int
maxAttributeBytes =
    1024


parseSetCookie : String -> Result RejectReason Parsed
parseSetCookie header =
    let
        ( name, value ) =
            splitPair (Maybe.withDefault "" (List.head (String.split ";" header)))

        size =
            utf8Length name + utf8Length value
    in
    if String.any isForbiddenControl header then
        Err ControlCharacter

    else if name == "" && value == "" then
        Err EmptyCookie

    else if size > maxPairBytes then
        Err (TooLarge size)

    else
        Ok
            { name = name
            , value = value
            , attributes = List.foldl applyAttribute noAttributes (List.drop 1 (String.split ";" header))
            }


{-| A pair with no equals sign is a nameless cookie whose value is the whole text.
-}
splitPair : String -> ( String, String )
splitPair pair =
    case List.head (String.indexes "=" pair) of
        Just i ->
            ( trimBlank (String.left i pair), trimBlank (String.dropLeft (i + 1) pair) )

        Nothing ->
            ( "", trimBlank pair )


noAttributes : Attributes
noAttributes =
    { domain = Nothing
    , path = Nothing
    , maxAge = Nothing
    , expires = Nothing
    , secure = False
    , httpOnly = False
    , sameSite = Unspecified
    , partitioned = False
    , joined = False
    , notes = []
    }


applyAttribute : String -> Attributes -> Attributes
applyAttribute raw before =
    let
        ( key, value ) =
            case List.head (String.indexes "=" raw) of
                Just i ->
                    ( trimBlank (String.left i raw), trimBlank (String.dropLeft (i + 1) raw) )

                Nothing ->
                    ( trimBlank raw, "" )

        attributes =
            { before | joined = before.joined || looksJoined key value }

        note text =
            { attributes | notes = attributes.notes ++ [ text ] }

        flag label set =
            if value == "" then
                set attributes

            else
                set (note (label ++ " has no value, so writing " ++ label ++ "=" ++ clip value ++ " still turns it on"))
    in
    if key == "" && value == "" then
        attributes

    else if utf8Length value > maxAttributeBytes then
        note (clip key ++ " is longer than 1024 bytes and was ignored")

    else
        case String.toLower key of
            "domain" ->
                { attributes | domain = Just value }

            "path" ->
                { attributes | path = Just value }

            "max-age" ->
                case parseMaxAge value of
                    Just seconds ->
                        { attributes | maxAge = Just seconds }

                    Nothing ->
                        note ("Max-Age=" ++ clip value ++ " is not a whole number and was ignored")

            "expires" ->
                case parseCookieDate value of
                    Just at ->
                        { attributes | expires = Just at }

                    Nothing ->
                        note ("Expires=" ++ clip value ++ " is not a date a browser can read and was ignored")

            "secure" ->
                flag "Secure" (\a -> { a | secure = True })

            "httponly" ->
                flag "HttpOnly" (\a -> { a | httpOnly = True })

            "partitioned" ->
                flag "Partitioned" (\a -> { a | partitioned = True })

            "samesite" ->
                case String.toLower value of
                    "strict" ->
                        { attributes | sameSite = Strict }

                    "lax" ->
                        { attributes | sameSite = Lax }

                    "none" ->
                        { attributes | sameSite = NoRestriction }

                    _ ->
                        let
                            noted =
                                note ("SameSite=" ++ clip value ++ " is not Strict, Lax or None, so the browser default applies")
                        in
                        { noted | sameSite = Unspecified }

            "priority" ->
                attributes

            _ ->
                if String.contains "=" raw || (String.length key <= 15 && String.all (\c -> Char.isAlpha c || c == '-') key) then
                    note ("unknown attribute " ++ clip key ++ " was ignored")

                else
                    -- This may be a piece of the cookie value, so it is not repeated here.
                    note "text after a semicolon is not an attribute, a cookie value cannot contain one"


{-| Set-Cookie cannot be comma joined. A proxy that does it anyway leaves the next
cookie's `name=` inside an attribute value of this one.
-}
looksJoined : String -> String -> Bool
looksJoined key value =
    let
        afterComma text =
            case List.head (String.indexes "," text) of
                Just i ->
                    let
                        tail =
                            trimBlank (String.dropLeft (i + 1) text)

                        ( token, rest ) =
                            splitWhere (\c -> c == '=' || c == ' ') tail
                    in
                    (token /= "" && String.startsWith "=" rest) || afterComma tail

                Nothing ->
                    False
    in
    afterComma value || afterComma (key ++ "=")


parseMaxAge : String -> Maybe Int
parseMaxAge text =
    let
        digits =
            if String.startsWith "-" text then
                String.dropLeft 1 text

            else
                text
    in
    if digits /= "" && String.all Char.isDigit digits then
        -- Anything past twelve digits is far beyond every cap.
        if String.length digits > 12 then
            Just
                (if digits == text then
                    999999999999

                 else
                    -1
                )

        else
            String.toInt text

    else
        Nothing



-- COOKIE DATES


{-| The forgiving date algorithm from RFC 6265 section 5.1.1. Returns epoch
seconds. It ignores the weekday and the zone, exactly like a browser.
-}
parseCookieDate : String -> Maybe Int
parseCookieDate text =
    let
        tokens =
            List.filter ((/=) "") (splitAll isDateDelimiter text)

        found =
            List.foldl readDateToken { time = Nothing, day = Nothing, month = Nothing, year = Nothing } tokens
    in
    case ( found.time, found.day, Maybe.map2 Tuple.pair found.month found.year ) of
        ( Just ( hour, minute, second ), Just day, Just ( month, shortYear ) ) ->
            let
                year =
                    if shortYear >= 70 && shortYear <= 99 then
                        shortYear + 1900

                    else if shortYear <= 69 then
                        shortYear + 2000

                    else
                        shortYear
            in
            if day < 1 || day > daysInMonth year month || year < 1601 || hour > 23 || minute > 59 || second > 59 then
                Nothing

            else
                Just (daysFromCivil year month day * 86400 + hour * 3600 + minute * 60 + second)

        _ ->
            Nothing


type alias DateParts =
    { time : Maybe ( Int, Int, Int )
    , day : Maybe Int
    , month : Maybe Int
    , year : Maybe Int
    }


readDateToken : String -> DateParts -> DateParts
readDateToken token parts =
    let
        digits =
            leadingDigits token

        number =
            String.toInt digits

        width =
            String.length digits
    in
    if parts.time == Nothing && readTime token /= Nothing then
        { parts | time = readTime token }

    else if parts.day == Nothing && width >= 1 && width <= 2 then
        { parts | day = number }

    else if parts.month == Nothing && readMonth token /= Nothing then
        { parts | month = readMonth token }

    else if parts.year == Nothing && width >= 2 && width <= 4 then
        { parts | year = number }

    else
        parts


readTime : String -> Maybe ( Int, Int, Int )
readTime token =
    let
        short text =
            if String.length text >= 1 && String.length text <= 2 && String.all Char.isDigit text then
                String.toInt text

            else
                Nothing
    in
    case String.split ":" token of
        h :: m :: s :: _ ->
            Maybe.map3 (\a b c -> ( a, b, c )) (short h) (short m) (short (leadingDigits s))

        _ ->
            Nothing


monthNames : List String
monthNames =
    [ "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec" ]


readMonth : String -> Maybe Int
readMonth token =
    let
        wanted =
            String.toLower (String.left 3 token)
    in
    List.indexedMap Tuple.pair monthNames
        |> List.filter (\( _, name ) -> String.toLower name == wanted)
        |> List.head
        |> Maybe.map (\( i, _ ) -> i + 1)


isDateDelimiter : Char -> Bool
isDateDelimiter c =
    let
        code =
            Char.toCode c

        within low high =
            code >= low && code <= high
    in
    code == 0x09 || within 0x20 0x2F || within 0x3B 0x40 || within 0x5B 0x60 || within 0x7B 0x7E


{-| Floor division that stays exact past 32 bits. The built in `//` truncates its
result to a signed 32 bit integer, which breaks on dates.
-}
floorDiv : Int -> Int -> Int
floorDiv a b =
    floor (toFloat a / toFloat b)


daysFromCivil : Int -> Int -> Int -> Int
daysFromCivil year month day =
    let
        y =
            if month <= 2 then
                year - 1

            else
                year

        era =
            floorDiv y 400

        yearOfEra =
            y - era * 400

        dayOfYear =
            floorDiv (153 * modBy 12 (month + 9) + 2) 5 + day - 1
    in
    era * 146097 + yearOfEra * 365 + floorDiv yearOfEra 4 - floorDiv yearOfEra 100 + dayOfYear - 719468


civilFromDays : Int -> ( Int, Int, Int )
civilFromDays days =
    let
        z =
            days + 719468

        era =
            floorDiv z 146097

        dayOfEra =
            z - era * 146097

        yearOfEra =
            floorDiv (dayOfEra - floorDiv dayOfEra 1460 + floorDiv dayOfEra 36524 - floorDiv dayOfEra 146096) 365

        dayOfYear =
            dayOfEra - (365 * yearOfEra + floorDiv yearOfEra 4 - floorDiv yearOfEra 100)

        shifted =
            floorDiv (5 * dayOfYear + 2) 153

        month =
            modBy 12 (shifted + 2) + 1

        year =
            yearOfEra
                + era
                * 400
                + (if month <= 2 then
                    1

                   else
                    0
                  )
    in
    ( year, month, dayOfYear - floorDiv (153 * shifted + 2) 5 + 1 )


daysInMonth : Int -> Int -> Int
daysInMonth year month =
    if month == 2 then
        if (modBy 4 year == 0 && modBy 100 year /= 0) || modBy 400 year == 0 then
            29

        else
            28

    else if List.member month [ 4, 6, 9, 11 ] then
        30

    else
        31


formatDate : Int -> String
formatDate seconds =
    let
        days =
            floorDiv seconds 86400

        rest =
            seconds - days * 86400

        ( year, month, day ) =
            civilFromDays days

        two n =
            String.padLeft 2 '0' (String.fromInt n)

        pick index names =
            Maybe.withDefault "" (List.head (List.drop index names))
    in
    pick (modBy 7 (days + 4)) [ "Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat" ]
        ++ ", "
        ++ two day
        ++ " "
        ++ pick (month - 1) monthNames
        ++ " "
        ++ String.padLeft 4 '0' (String.fromInt year)
        ++ " "
        ++ two (floorDiv rest 3600)
        ++ ":"
        ++ two (modBy 60 (floorDiv rest 60))
        ++ ":"
        ++ two (modBy 60 rest)
        ++ " GMT"



-- STORING


type RejectReason
    = ControlCharacter
    | EmptyCookie
    | TooLarge Int
    | DomainNotAscii
    | DomainMismatch String String
    | DomainIsPublicSuffix String
    | SecureOverHttp
    | SecureCookieProtected
    | SetCrossSite SameSite
    | NoneWithoutSecure
    | PrefixRule String (List String)
    | NamelessPrefix
    | HttpOnlyFromScript
    | HttpOnlyProtected
    | PartitionedWithoutSecure
    | ThirdPartyRefused
    | NotCredentialed Credentials


{-| `DeletedNothing` is the quiet failure: a valid deletion that matched no cookie.
-}
type SetOutcome
    = Stored Cookie
    | Replaced Cookie
    | Deleted Cookie
    | DeletedNothing Cookie
    | Rejected (List RejectReason)


type alias SetResult =
    { name : String
    , outcome : SetOutcome
    , isDeletion : Bool
    , notes : List String
    , joined : Bool
    }


{-| Process one Set-Cookie line, or one document.cookie write when the context is
`ScriptAccess`. The label names the step in later explanations. Every independent
reason for a refusal is reported, not only the first.
-}
storeCookie : Config -> Suffixes -> Context -> String -> String -> Jar -> ( Jar, SetResult )
storeCookie config suffixes context label header ((Jar jar) as original) =
    case parseSetCookie header of
        Err reason ->
            let
                name =
                    clip (Tuple.first (splitPair (Maybe.withDefault "" (List.head (String.split ";" header)))))
            in
            ( addLog name label ("rejected, " ++ rejectText reason) original
            , { name = name, outcome = Rejected [ reason ], isDeletion = False, notes = [], joined = False }
            )

        Ok parsed ->
            let
                attributes =
                    parsed.attributes

                scope =
                    resolveDomain suffixes context.url.host attributes.domain

                expiry =
                    resolveExpiry config context attributes

                deleting =
                    case expiry.at of
                        Just at ->
                            at <= context.now

                        Nothing ->
                            False

                ( path, pathNotes ) =
                    resolvePath context.url.path attributes.path

                thirdParty =
                    isThirdParty config suffixes context

                partitioned =
                    attributes.partitioned && config.partitionedSupported

                partition =
                    if partitioned || (thirdParty && config.thirdParty == ThirdPartyIsolated) then
                        Just (partitionKey config suffixes context)

                    else
                        Nothing

                cookie =
                    { name = parsed.name
                    , value = parsed.value
                    , domain = scope.domain
                    , hostOnly = scope.hostOnly
                    , path = path
                    , secure = attributes.secure
                    , httpOnly = attributes.httpOnly
                    , sameSite = attributes.sameSite
                    , partitioned = partitioned
                    , partition = partition
                    , created = context.now
                    , order = jar.nextOrder
                    , lastAccess = context.now
                    , expires = expiry.at
                    , setBy = context.url.host
                    , setAt = label
                    }

                existing =
                    List.head (List.filter (sameIdentity cookie) jar.cookies)

                reasons =
                    maybeToList scope.problem
                        ++ contextProblems config suffixes context cookie thirdParty
                        ++ prefixProblems config context cookie (attributes.path == Just "/")
                        ++ jarProblems config context cookie existing jar.cookies

                notes =
                    attributes.notes
                        ++ scope.notes
                        ++ (if deleting then
                                []

                            else
                                expiry.notes ++ pathNotes
                           )
                        ++ (if attributes.partitioned && not partitioned then
                                [ "Partitioned is not supported by this profile and was ignored" ]

                            else
                                []
                           )

                finish outcome =
                    { name = parsed.name, outcome = outcome, isDeletion = deleting, notes = notes, joined = attributes.joined }

                others =
                    List.filter (not << sameIdentity cookie) jar.cookies
            in
            if not (List.isEmpty reasons) then
                ( addLog parsed.name
                    label
                    ((if deleting then
                        "deletion rejected, "

                      else
                        "rejected, "
                     )
                        ++ String.join "; " (List.map rejectText reasons)
                    )
                    original
                , finish (Rejected reasons)
                )

            else if deleting then
                case existing of
                    Just old ->
                        ( addLog parsed.name label "deleted" (Jar { jar | cookies = others }), finish (Deleted old) )

                    Nothing ->
                        ( addLog parsed.name label "deletion matched no cookie" original, finish (DeletedNothing cookie) )

            else
                let
                    kept =
                        case existing of
                            Just old ->
                                { cookie | created = old.created, order = old.order }

                            Nothing ->
                                cookie

                    next =
                        Jar { jar | cookies = others ++ [ kept ], nextOrder = jar.nextOrder + 1 }
                in
                ( addLog parsed.name label "stored" next |> evict config suffixes label kept
                , finish
                    (if existing == Nothing then
                        Stored kept

                     else
                        Replaced kept
                    )
                )


type alias Scope =
    { domain : String
    , hostOnly : Bool
    , problem : Maybe RejectReason
    , notes : List String
    }


resolveDomain : Suffixes -> String -> Maybe String -> Scope
resolveDomain suffixes host attribute =
    let
        raw =
            String.toLower (Maybe.withDefault "" attribute)

        domain =
            if String.startsWith "." raw then
                String.dropLeft 1 raw

            else
                raw

        hostScope =
            { domain = host, hostOnly = True, problem = Nothing, notes = [] }
    in
    if domain == "" then
        hostScope

    else if String.any (\c -> Char.toCode c > 127) domain then
        { hostScope | problem = Just DomainNotAscii }

    else if domain == host && (isIpAddress host || publicSuffix suffixes domain == domain) then
        { hostScope | notes = [ "Domain=" ++ clip domain ++ " cannot be shared, so the cookie became host-only" ] }

    else if not (domainMatches host domain) then
        { hostScope | problem = Just (DomainMismatch (clip domain) host) }

    else if publicSuffix suffixes domain == domain then
        { hostScope | problem = Just (DomainIsPublicSuffix domain) }

    else
        { domain = domain, hostOnly = False, problem = Nothing, notes = [] }


resolvePath : String -> Maybe String -> ( String, List String )
resolvePath requestPath attribute =
    let
        fallback =
            defaultPath requestPath

        scoped why =
            if fallback == "/" then
                []

            else
                [ why ++ ", so the cookie is limited to " ++ fallback ]
    in
    case attribute of
        Just path ->
            if String.startsWith "/" path then
                ( path, [] )

            else
                ( fallback, scoped ("Path=" ++ clip path ++ " does not start with a slash") )

        Nothing ->
            ( fallback, scoped "no Path was given" )


{-| Max-Age beats Expires no matter which came last. Both are capped.
-}
resolveExpiry : Config -> Context -> Attributes -> { at : Maybe Int, notes : List String }
resolveExpiry config context attributes =
    let
        limit =
            case ( context.kind, config.scriptMaxAgeSeconds ) of
                ( ScriptAccess, Just seconds ) ->
                    min seconds config.maxAgeSeconds

                _ ->
                    config.maxAgeSeconds

        latest =
            context.now + limit

        capped at =
            if at > latest then
                { at = Just latest, notes = [ "lifetime capped at " ++ durationText limit ] }

            else
                { at = Just at, notes = [] }
    in
    case ( attributes.maxAge, attributes.expires ) of
        ( Just seconds, _ ) ->
            if seconds <= 0 then
                { at = Just (context.now - 1), notes = [] }

            else
                capped (context.now + seconds)

        ( Nothing, Just at ) ->
            capped at

        ( Nothing, Nothing ) ->
            { at = Nothing, notes = [] }


contextProblems : Config -> Suffixes -> Context -> Cookie -> Bool -> List RejectReason
contextProblems config suffixes context cookie thirdParty =
    List.filterMap identity
        [ when (not (credentialsAllowed context)) (NotCredentialed context.credentials)
        , when (cookie.secure && not (isSecureUrl config context.url)) SecureOverHttp
        , when (cookie.httpOnly && context.kind == ScriptAccess) HttpOnlyFromScript
        , when (cookie.sameSite == NoRestriction && not cookie.secure && config.noneRequiresSecure) NoneWithoutSecure
        , when (cookie.partitioned && not cookie.secure) PartitionedWithoutSecure
        , when
            (isSiteRestricted config cookie.sameSite
                && context.kind
                /= TopNavigation
                && not (isSameSiteRequest config suffixes context)
            )
            (SetCrossSite cookie.sameSite)
        , when (thirdParty && config.thirdParty == ThirdPartyBlocked && not cookie.partitioned) ThirdPartyRefused
        ]


prefixProblems : Config -> Context -> Cookie -> Bool -> List RejectReason
prefixProblems config context cookie explicitRoot =
    let
        lowered =
            String.toLower cookie.name

        needsSecure =
            when (not cookie.secure) "Secure"

        needsHost =
            [ when (not cookie.hostOnly) "no Domain attribute", when (not explicitRoot) "Path=/" ]

        needsHttp =
            [ when (not cookie.httpOnly) "HttpOnly", when (context.kind == ScriptAccess) "an HTTP response, not a script" ]

        rules =
            (if config.httpPrefixesSupported then
                [ ( "__Host-Http-", needsSecure :: needsHost ++ needsHttp ), ( "__Http-", needsSecure :: needsHttp ) ]

             else
                []
            )
                ++ [ ( "__Host-", needsSecure :: needsHost ), ( "__Secure-", [ needsSecure ] ) ]

        applies text ( prefix, _ ) =
            String.startsWith (String.toLower prefix) text
    in
    if cookie.name == "" then
        if List.any (applies (String.toLower cookie.value)) rules then
            [ NamelessPrefix ]

        else
            []

    else
        case List.filter (applies lowered) rules of
            ( prefix, needs ) :: _ ->
                case List.filterMap identity needs of
                    [] ->
                        []

                    missing ->
                        [ PrefixRule prefix missing ]

            [] ->
                []


jarProblems : Config -> Context -> Cookie -> Maybe Cookie -> List Cookie -> List RejectReason
jarProblems config context cookie existing cookies =
    let
        shadowsSecure old =
            old.secure
                && old.name
                == cookie.name
                && (domainMatches old.domain cookie.domain || domainMatches cookie.domain old.domain)
                && pathMatches cookie.path old.path

        existingIsHttpOnly =
            Maybe.withDefault False (Maybe.map .httpOnly existing)
    in
    List.filterMap identity
        [ when
            (not cookie.secure && not (isSecureUrl config context.url) && List.any shadowsSecure cookies)
            SecureCookieProtected
        , when (context.kind == ScriptAccess && existingIsHttpOnly) HttpOnlyProtected
        ]


{-| Browsers cap the cookies per site and drop a whole batch when the cap is passed.
Cookies without Secure go first, then the least recently used.
-}
evict : Config -> Suffixes -> String -> Cookie -> Jar -> Jar
evict config suffixes label newest ((Jar jar) as original) =
    let
        site =
            siteHost suffixes newest.domain

        ( group, others ) =
            List.partition (\c -> c.partition == newest.partition && siteHost suffixes c.domain == site) jar.cookies

        rank cookie =
            ( if cookie.secure then
                1

              else
                0
            , cookie.lastAccess
            , cookie.order
            )

        excess =
            List.length group - config.evictDownTo

        ranked =
            List.sortBy rank group
    in
    if List.length group <= config.maxCookiesPerSite then
        original

    else
        List.foldl
            (\c -> addLog c.name label ("evicted, " ++ site ++ " went over " ++ String.fromInt config.maxCookiesPerSite ++ " cookies"))
            (Jar { jar | cookies = others ++ List.drop excess ranked })
            (List.take excess ranked)


addLog : String -> String -> String -> Jar -> Jar
addLog name label text (Jar jar) =
    Jar { jar | log = { name = name, at = label, text = text } :: jar.log }


purgeExpired : Int -> String -> Jar -> Jar
purgeExpired now label (Jar jar) =
    let
        ( gone, live ) =
            List.partition (isExpired now) jar.cookies

        expiryDate cookie =
            formatDate (Maybe.withDefault now cookie.expires)
    in
    List.foldl (\c -> addLog c.name label ("expired at " ++ expiryDate c)) (Jar { jar | cookies = live }) gone



-- RETRIEVING


type WithheldReason
    = OtherHost String
    | OtherPath String
    | NeedsHttps
    | HiddenFromScript
    | StrictCrossSite
    | LaxCrossSite Kind String
    | GraceExpired
    | CredentialsNotSent Credentials
    | ThirdPartyWithheld
    | UnpartitionedIsolated
    | OtherPartition PartitionKey


{-| `viaGrace` marks a cookie that only went out because it is under two minutes old.
-}
type alias Sent =
    { cookie : Cookie
    , viaGrace : Bool
    }


type alias Retrieval =
    { sent : List Sent
    , withheld : List ( Cookie, List WithheldReason )
    }


{-| Pick the cookies for a request, in header order, and explain the ones left out.
Cookies from unrelated sites are not mentioned.
-}
retrieve : Config -> Suffixes -> Context -> Jar -> ( Jar, Retrieval )
retrieve config suffixes context (Jar jar) =
    let
        sameSite =
            isSameSiteRequest config suffixes context

        thirdParty =
            isThirdParty config suffixes context

        key =
            partitionKey config suffixes context

        site =
            siteHost suffixes context.url.host

        related =
            List.filter (\c -> not (isExpired context.now c) && siteHost suffixes c.domain == site) jar.cookies

        judge cookie =
            let
                siteReasons =
                    siteProblems config context sameSite cookie
            in
            ( cookie
            , List.filterMap identity
                [ when (not (coversHost context.url.host cookie)) (OtherHost cookie.domain)
                , when (not (credentialsAllowed context)) (CredentialsNotSent context.credentials)
                , partitionProblem config thirdParty key cookie
                , when (not (pathMatches context.url.path cookie.path)) (OtherPath cookie.path)
                , when (cookie.secure && not (isSecureUrl config context.url)) NeedsHttps
                , when (cookie.httpOnly && context.kind == ScriptAccess) HiddenFromScript
                ]
                ++ siteReasons.problems
            , siteReasons.viaGrace
            )

        judged =
            List.map judge related

        sending =
            judged
                |> List.filter (\( _, reasons, _ ) -> List.isEmpty reasons)
                |> List.map (\( cookie, _, grace ) -> { cookie = cookie, viaGrace = grace })
                |> List.sortBy (\s -> ( negate (String.length s.cookie.path), s.cookie.created, s.cookie.order ))

        touch cookie =
            if List.any (\s -> sameIdentity s.cookie cookie) sending then
                { cookie | lastAccess = context.now }

            else
                cookie
    in
    ( Jar { jar | cookies = List.map touch jar.cookies }
    , { sent = sending
      , withheld =
            judged
                |> List.filter (\( _, reasons, _ ) -> not (List.isEmpty reasons))
                |> List.map (\( cookie, reasons, _ ) -> ( cookie, reasons ))
      }
    )


siteProblems : Config -> Context -> Bool -> Cookie -> { problems : List WithheldReason, viaGrace : Bool }
siteProblems config context sameSite cookie =
    let
        fine =
            { problems = [], viaGrace = False }

        safeNavigation =
            context.kind == TopNavigation && List.member context.method [ "GET", "HEAD", "OPTIONS", "TRACE" ]

        held =
            { problems = [ LaxCrossSite context.kind context.method ], viaGrace = False }
    in
    if sameSite || not (isSiteRestricted config cookie.sameSite) then
        fine

    else if cookie.sameSite == Strict then
        { problems = [ StrictCrossSite ], viaGrace = False }

    else if safeNavigation then
        fine

    else if context.kind == TopNavigation && cookie.sameSite == Unspecified && config.laxPostGraceSeconds > 0 then
        if context.now - cookie.created <= config.laxPostGraceSeconds then
            { problems = [], viaGrace = True }

        else
            { problems = [ LaxCrossSite context.kind context.method, GraceExpired ], viaGrace = False }

    else
        held


partitionProblem : Config -> Bool -> PartitionKey -> Cookie -> Maybe WithheldReason
partitionProblem config thirdParty key cookie =
    case cookie.partition of
        Just own ->
            when (own /= key) (OtherPartition own)

        Nothing ->
            if not thirdParty then
                Nothing

            else
                case config.thirdParty of
                    ThirdPartyAllowed ->
                        Nothing

                    ThirdPartyBlocked ->
                        Just ThirdPartyWithheld

                    ThirdPartyIsolated ->
                        Just UnpartitionedIsolated


{-| The Cookie header value. This one does contain the cookie values.
-}
cookieHeader : List Sent -> String
cookieHeader sending =
    let
        pair s =
            if s.cookie.name == "" then
                s.cookie.value

            else
                s.cookie.name ++ "=" ++ s.cookie.value
    in
    String.join "; " (List.map pair sending)


{-| The Set-Cookie line that really removes this cookie.
-}
deletionHeader : Cookie -> String
deletionHeader cookie =
    String.join "; "
        ([ cookie.name ++ "=", "Max-Age=0", "Path=" ++ cookie.path ]
            ++ List.filterMap identity
                [ when (not cookie.hostOnly) ("Domain=" ++ cookie.domain)
                , when cookie.secure "Secure"
                , when cookie.httpOnly "HttpOnly"
                , case cookie.sameSite of
                    Strict ->
                        Just "SameSite=Strict"

                    Lax ->
                        Just "SameSite=Lax"

                    NoRestriction ->
                        Just "SameSite=None"

                    Unspecified ->
                        Nothing
                , when cookie.partitioned "Partitioned"
                ]
        )



-- EXPLANATIONS


sameSiteText : SameSite -> String
sameSiteText sameSite =
    case sameSite of
        Strict ->
            "SameSite=Strict"

        Lax ->
            "SameSite=Lax"

        NoRestriction ->
            "SameSite=None"

        Unspecified ->
            "a missing SameSite, treated as Lax,"


credentialsText : Credentials -> String
credentialsText credentials =
    case credentials of
        Omit ->
            "credentials omit"

        SameOrigin ->
            "credentials same-origin"

        Include ->
            "credentials include"


partitionText : PartitionKey -> String
partitionText key =
    key.topLevelSite
        ++ (if key.crossSiteAncestor then
                " (embedded cross-site)"

            else
                " (first party)"
           )


rejectText : RejectReason -> String
rejectText reason =
    case reason of
        ControlCharacter ->
            "the line contains a control character"

        EmptyCookie ->
            "both name and value are empty"

        TooLarge size ->
            "name plus value is " ++ String.fromInt size ++ " bytes, the limit is " ++ String.fromInt maxPairBytes

        DomainNotAscii ->
            "the Domain attribute has non ASCII characters, write it in punycode"

        DomainMismatch domain host ->
            "Domain=" ++ domain ++ " does not cover the responding host " ++ host

        DomainIsPublicSuffix domain ->
            domain ++ " is a public suffix, nobody may set a cookie for all of it"

        SecureOverHttp ->
            "a Secure cookie cannot be set from a plain http URL"

        SecureCookieProtected ->
            "a Secure cookie with this name exists and plain http may not shadow it"

        SetCrossSite sameSite ->
            sameSiteText sameSite ++ " cannot be set from a cross-site frame, subresource or script"

        NoneWithoutSecure ->
            "SameSite=None requires Secure"

        PrefixRule prefix missing ->
            "the " ++ prefix ++ " prefix requires " ++ String.join " and " missing

        NamelessPrefix ->
            "a cookie with no name may not have a value that imitates a name prefix"

        HttpOnlyFromScript ->
            "a script cannot set an HttpOnly cookie"

        HttpOnlyProtected ->
            "a script cannot change or delete an HttpOnly cookie"

        PartitionedWithoutSecure ->
            "Partitioned requires Secure"

        ThirdPartyRefused ->
            "this profile blocks third party cookies that are not Partitioned"

        NotCredentialed credentials ->
            "the request ran with " ++ credentialsText credentials ++ ", so Set-Cookie on the response is ignored"


rejectCode : RejectReason -> String
rejectCode reason =
    case reason of
        ControlCharacter ->
            "control-character"

        EmptyCookie ->
            "empty-cookie"

        TooLarge _ ->
            "too-large"

        DomainNotAscii ->
            "domain-not-ascii"

        DomainMismatch _ _ ->
            "domain-mismatch"

        DomainIsPublicSuffix _ ->
            "public-suffix"

        SecureOverHttp ->
            "secure-over-http"

        SecureCookieProtected ->
            "secure-cookie-protected"

        SetCrossSite _ ->
            "set-cross-site"

        NoneWithoutSecure ->
            "none-without-secure"

        PrefixRule _ _ ->
            "prefix-rule"

        NamelessPrefix ->
            "nameless-prefix"

        HttpOnlyFromScript ->
            "httponly-from-script"

        HttpOnlyProtected ->
            "httponly-protected"

        PartitionedWithoutSecure ->
            "partitioned-without-secure"

        ThirdPartyRefused ->
            "third-party-blocked"

        NotCredentialed _ ->
            "not-credentialed"


withheldText : WithheldReason -> String
withheldText reason =
    case reason of
        OtherHost domain ->
            "it belongs to " ++ domain ++ ", which does not cover this host"

        OtherPath path ->
            "its Path=" ++ clip path ++ " does not cover this URL"

        NeedsHttps ->
            "it is Secure and this URL is plain http"

        HiddenFromScript ->
            "it is HttpOnly and scripts cannot read it"

        StrictCrossSite ->
            "it is SameSite=Strict and the request is cross-site"

        LaxCrossSite kind method ->
            if kind == TopNavigation then
                "it is treated as SameSite=Lax and a cross-site " ++ method ++ " navigation does not carry it"

            else
                "it is treated as SameSite=Lax and a cross-site " ++ kindText kind ++ " does not carry it"

        GraceExpired ->
            "it has no SameSite attribute and is too old for the short grace period on cross-site POST"

        CredentialsNotSent credentials ->
            "the request ran with " ++ credentialsText credentials

        ThirdPartyWithheld ->
            "this profile blocks third party cookies that are not Partitioned"

        UnpartitionedIsolated ->
            "it was set first party and this profile gives embedded content a separate jar"

        OtherPartition key ->
            "it lives in the partition of " ++ partitionText key


withheldCode : WithheldReason -> String
withheldCode reason =
    case reason of
        OtherHost _ ->
            "other-host"

        OtherPath _ ->
            "other-path"

        NeedsHttps ->
            "needs-https"

        HiddenFromScript ->
            "hidden-from-script"

        StrictCrossSite ->
            "strict-cross-site"

        LaxCrossSite _ _ ->
            "lax-cross-site"

        GraceExpired ->
            "grace-expired"

        CredentialsNotSent _ ->
            "credentials-not-sent"

        ThirdPartyWithheld ->
            "third-party-blocked"

        UnpartitionedIsolated ->
            "third-party-isolated"

        OtherPartition _ ->
            "other-partition"


kindText : Kind -> String
kindText kind =
    case kind of
        TopNavigation ->
            "top level navigation"

        FrameNavigation ->
            "frame load"

        Subresource ->
            "subresource request"

        ScriptAccess ->
            "document.cookie access"


displayName : String -> String
displayName name =
    if name == "" then
        "(no name)"

    else
        name


identityText : Cookie -> String
identityText cookie =
    (if cookie.hostOnly then
        "host-only on " ++ cookie.domain

     else
        "Domain=" ++ cookie.domain
    )
        ++ ", Path="
        ++ clip cookie.path
        ++ (case cookie.partition of
                Just key ->
                    ", partition " ++ partitionText key

                Nothing ->
                    ""
           )


durationText : Int -> String
durationText seconds =
    if seconds >= 86400 && modBy 86400 seconds == 0 then
        String.fromInt (floorDiv seconds 86400) ++ " days"

    else
        String.fromInt seconds ++ " seconds"



-- SCENARIOS


{-| Names a hop must or must not send, and must or must not have in the jar once its
response is handled. `sentExactly` also checks the order.
-}
type alias Expectation =
    { sent : List String
    , notSent : List String
    , sentExactly : Maybe (List String)
    , stored : List String
    , notStored : List String
    }


type alias Hop =
    { url : Url
    , method : String
    , setCookies : List String
    , expect : Expectation
    , expectIn : Dict String Expectation
    }


type alias Step =
    { label : String
    , after : Int
    , kind : Kind
    , initiator : Maybe Url
    , page : Maybe Url
    , frames : List Url
    , credentials : Credentials
    , hops : List Hop
    }


type alias Scenario =
    { configs : List Config
    , suffixes : Suffixes
    , start : Int
    , failOn : Maybe Severity
    , steps : List Step
    }


noExpectation : Expectation
noExpectation =
    { sent = [], notSent = [], sentExactly = Nothing, stored = [], notStored = [] }


{-| Strict on purpose. An unknown field is an error, because a misspelled `expect`
would otherwise turn a failing test into a passing one.
-}
scenarioDecoder : Decoder Scenario
scenarioDecoder =
    D.succeed (\profiles change suffixes start failOn steps -> ( Scenario profiles suffixes start failOn steps, change ))
        |> field "profiles" (D.list profileDecoder) [ chromium, firefox, safari ]
        |> field "config" overridesDecoder identity
        |> andMap (D.map mergeWithDefaults (withDefault "publicSuffixes" suffixesDecoder (parseSuffixes "")))
        |> field "start" startDecoder 1767225600
        |> field "failOn" failOnDecoder (Just High)
        |> andMap (D.field "steps" (D.list stepDecoder))
        |> strictObject [ "description", "profiles", "config", "publicSuffixes", "start", "failOn", "steps" ]
        |> D.map (\( scenario, change ) -> { scenario | configs = List.map change scenario.configs })
        |> D.andThen checkScenario


mergeWithDefaults : Suffixes -> Suffixes
mergeWithDefaults extra =
    mergeSuffixes defaultSuffixes extra


profileDecoder : Decoder Config
profileDecoder =
    D.string
        |> D.andThen
            (\name ->
                case profileByName name of
                    Just config ->
                        D.succeed config

                    Nothing ->
                        D.fail ("unknown profile " ++ name ++ ", use chromium, firefox or safari")
            )


suffixesDecoder : Decoder Suffixes
suffixesDecoder =
    D.oneOf
        [ D.map parseSuffixes D.string
        , D.map (parseSuffixes << String.join "\n") (D.list D.string)
        ]


startDecoder : Decoder Int
startDecoder =
    D.oneOf
        [ D.int
        , D.string
            |> D.andThen
                (\text ->
                    case parseCookieDate text of
                        Just at ->
                            D.succeed at

                        Nothing ->
                            D.fail "start must be epoch seconds or a date such as Tue, 22 Dec 2026 10:00:00 GMT"
                )
        ]


failOnDecoder : Decoder (Maybe Severity)
failOnDecoder =
    choice "failOn" [ ( "high", Just High ), ( "medium", Just Medium ), ( "low", Just Low ), ( "never", Nothing ) ]


{-| Overrides apply to every selected profile, so one policy question can be asked
across all of them.
-}
overridesDecoder : Decoder (Config -> Config)
overridesDecoder =
    let
        override name decoder set =
            field name (D.map set decoder) identity

        thirdParty =
            choice "thirdParty" [ ( "allow", ThirdPartyAllowed ), ( "block", ThirdPartyBlocked ), ( "isolate", ThirdPartyIsolated ) ]

        unspecified =
            choice "unspecifiedSameSite" [ ( "lax", LaxByDefault ), ( "none", NoneByDefault ) ]

        compose a b c d e f g h =
            a >> b >> c >> d >> e >> f >> g >> h
    in
    D.succeed compose
        |> override "thirdParty" thirdParty (\v c -> { c | thirdParty = v })
        |> override "unspecifiedSameSite" unspecified (\v c -> { c | unspecifiedSameSite = v })
        |> override "laxPostGraceSeconds" D.int (\v c -> { c | laxPostGraceSeconds = v })
        |> override "considerRedirectChain" D.bool (\v c -> { c | considerRedirectChain = v })
        |> override "partitionedSupported" D.bool (\v c -> { c | partitionedSupported = v })
        |> override "schemefulSameSite" D.bool (\v c -> { c | schemefulSameSite = v })
        |> override "trustLocalhost" D.bool (\v c -> { c | trustLocalhost = v })
        |> override "maxHeaderBytes" D.int (\v c -> { c | maxHeaderBytes = v })
        |> strictObject
            [ "thirdParty"
            , "unspecifiedSameSite"
            , "laxPostGraceSeconds"
            , "considerRedirectChain"
            , "partitionedSupported"
            , "schemefulSameSite"
            , "trustLocalhost"
            , "maxHeaderBytes"
            ]


type alias StepShape =
    { key : String
    , kind : Kind
    , needsPage : Bool
    , credentials : Credentials
    , cookieField : String
    , fields : List String
    }


stepShapes : List StepShape
stepShapes =
    [ StepShape "navigate" TopNavigation False Include "setCookie" [ "from", "method", "setCookie", "redirects" ]
    , StepShape "frame" FrameNavigation True Include "setCookie" [ "page", "frames", "from", "method", "setCookie", "redirects" ]
    , StepShape "fetch" Subresource True SameOrigin "setCookie" [ "page", "frames", "method", "credentials", "setCookie", "redirects" ]
    , StepShape "load" Subresource True Include "setCookie" [ "page", "frames", "method", "credentials", "setCookie", "redirects" ]
    , StepShape "script" ScriptAccess False Include "write" [ "page", "frames", "write" ]
    ]


stepDecoder : Decoder Step
stepDecoder =
    D.keyValuePairs D.value
        |> D.andThen
            (\pairs ->
                case List.filter (\shape -> List.any (\( key, _ ) -> key == shape.key) pairs) stepShapes of
                    [ shape ] ->
                        shapedStepDecoder shape

                    _ ->
                        D.fail "a step needs exactly one of navigate, frame, fetch, load or script"
            )


type alias RawHop =
    { status : Int
    , location : String
    , setCookies : List String
    , expect : Expectation
    , expectIn : Dict String Expectation
    }


shapedStepDecoder : StepShape -> Decoder Step
shapedStepDecoder shape =
    let
        pageDecoder =
            if shape.needsPage then
                D.map Just (D.field "page" urlDecoder)

            else
                withDefault "page" (D.map Just urlDecoder) Nothing
    in
    D.succeed
        (\url method setCookies expect expectIn redirects label after initiator page frames credentials ->
            followRedirects url method redirects
                |> Result.map
                    (\later ->
                        { label = label
                        , after = after
                        , kind = shape.kind
                        , initiator = initiator
                        , page = page
                        , frames = frames
                        , credentials = credentials
                        , hops =
                            { url = url
                            , method = method
                            , setCookies = setCookies
                            , expect = expect
                            , expectIn = expectIn
                            }
                                :: later
                        }
                    )
        )
        |> andMap (D.field shape.key urlDecoder)
        |> andMap (D.map String.toUpper (withDefault "method" D.string "GET"))
        |> field shape.cookieField oneOrMany []
        |> field "expect" expectationDecoder noExpectation
        |> field "expectIn" (D.dict expectationDecoder) Dict.empty
        |> field "redirects" (D.list redirectDecoder) []
        |> field "label" D.string shape.key
        |> field "after" durationDecoder 0
        |> field "from" (D.nullable urlDecoder) Nothing
        |> andMap pageDecoder
        |> field "frames" (D.list urlDecoder) []
        |> field "credentials" credentialsDecoder shape.credentials
        |> strictObject (shape.key :: [ "label", "after", "expect", "expectIn" ] ++ shape.fields)
        |> D.andThen fromResult
        |> D.andThen
            (\step ->
                if step.page == Nothing && not (List.isEmpty step.frames) then
                    D.fail "frames needs page, the top level document"

                else
                    D.succeed step
            )


redirectDecoder : Decoder RawHop
redirectDecoder =
    D.succeed RawHop
        |> field "status" (choiceInt [ 301, 302, 303, 307, 308 ]) 302
        |> andMap (D.field "url" D.string)
        |> field "setCookie" oneOrMany []
        |> field "expect" expectationDecoder noExpectation
        |> field "expectIn" (D.dict expectationDecoder) Dict.empty
        |> strictObject [ "status", "url", "setCookie", "expect", "expectIn" ]


{-| Apply the method rewrite each status causes: 303 always becomes GET, 301 and 302
turn POST into GET, 307 and 308 keep the method.
-}
followRedirects : Url -> String -> List RawHop -> Result String (List Hop)
followRedirects from method raw =
    case raw of
        [] ->
            Ok []

        next :: rest ->
            let
                nextMethod =
                    if next.status == 303 && method /= "HEAD" then
                        "GET"

                    else if List.member next.status [ 301, 302 ] && method == "POST" then
                        "GET"

                    else
                        method
            in
            resolveLocation from next.location
                |> Result.andThen
                    (\url ->
                        followRedirects url nextMethod rest
                            |> Result.map
                                ((::)
                                    { url = url
                                    , method = nextMethod
                                    , setCookies = next.setCookies
                                    , expect = next.expect
                                    , expectIn = next.expectIn
                                    }
                                )
                    )


expectationDecoder : Decoder Expectation
expectationDecoder =
    D.succeed Expectation
        |> field "sent" oneOrMany []
        |> field "notSent" oneOrMany []
        |> field "sentExactly" (D.map Just (D.list D.string)) Nothing
        |> field "stored" oneOrMany []
        |> field "notStored" oneOrMany []
        |> strictObject [ "sent", "notSent", "sentExactly", "stored", "notStored" ]


credentialsDecoder : Decoder Credentials
credentialsDecoder =
    choice "credentials" [ ( "omit", Omit ), ( "same-origin", SameOrigin ), ( "include", Include ) ]


{-| Seconds as a number, or text such as 90s, 5m, 2h and 10d.
-}
durationDecoder : Decoder Int
durationDecoder =
    let
        fromText text =
            let
                unit =
                    case String.right 1 text of
                        "s" ->
                            1

                        "m" ->
                            60

                        "h" ->
                            3600

                        "d" ->
                            86400

                        _ ->
                            0
            in
            case ( unit, String.toInt (String.dropRight 1 text) ) of
                ( 0, _ ) ->
                    D.fail "after must look like 90s, 5m, 2h or 10d"

                ( _, Just n ) ->
                    D.succeed (n * unit)

                _ ->
                    D.fail "after must look like 90s, 5m, 2h or 10d"
    in
    D.oneOf [ D.int, D.string |> D.andThen fromText ]
        |> D.andThen
            (\seconds ->
                if seconds < 0 then
                    D.fail "after cannot be negative, time only moves forward"

                else
                    D.succeed seconds
            )


urlDecoder : Decoder Url
urlDecoder =
    D.andThen (fromResult << parseUrl) D.string


{-| Catch tests that cannot fail: an expectation that a cookie is absent proves
nothing when no step ever tries to set a cookie of that name.
-}
checkScenario : Scenario -> Decoder Scenario
checkScenario scenario =
    let
        hops =
            List.concatMap .hops scenario.steps

        nameOf header =
            Tuple.first (splitPair (Maybe.withDefault "" (List.head (String.split ";" header))))

        known =
            Set.fromList (List.concatMap (\hop -> List.map nameOf hop.setCookies) hops)

        profiles =
            List.map .profile scenario.configs

        expectations =
            List.concatMap (\hop -> hop.expect :: Dict.values hop.expectIn) hops

        unknownNames =
            List.concatMap (\e -> e.notSent ++ e.notStored) expectations
                |> List.filter (\name -> not (Set.member name known))

        unknownProfiles =
            List.concatMap (\hop -> Dict.keys hop.expectIn) hops
                |> List.filter (\name -> profileByName name == Nothing)
    in
    if List.isEmpty scenario.steps then
        D.fail "steps is empty"

    else if List.isEmpty profiles then
        D.fail "profiles is empty"

    else
        case ( unknownNames, unknownProfiles ) of
            ( name :: _, _ ) ->
                D.fail ("an expectation says " ++ displayName name ++ " must be absent, but no step ever sets a cookie with that name")

            ( [], name :: _ ) ->
                D.fail ("expectIn names " ++ name ++ ", which is not a profile")

            ( [], [] ) ->
                D.succeed scenario



-- RUNNING


type Severity
    = High
    | Medium
    | Low


type alias Finding =
    { severity : Severity
    , code : String
    , cookie : String
    , at : String
    , message : String
    , fix : String
    }


type alias HopReport =
    { label : String
    , time : Int
    , kind : Kind
    , method : String
    , url : String
    , sameSite : Bool
    , thirdParty : Bool
    , retrieval : Retrieval
    , results : List SetResult
    , checked : Int
    , failures : List String
    }


type alias ProfileReport =
    { profile : String
    , hops : List HopReport
    , findings : List Finding
    , jar : Jar
    }


type alias Progress =
    { jar : Jar
    , now : Int
    , hops : List HopReport
    , findings : List Finding
    }


{-| Replay the scenario from an empty jar, once for every profile.
-}
run : Scenario -> List ProfileReport
run scenario =
    let
        runProfile config =
            let
                final =
                    List.foldl (runStep config scenario.suffixes)
                        { jar = emptyJar, now = scenario.start, hops = [], findings = [] }
                        (List.indexedMap Tuple.pair scenario.steps)
            in
            { profile = config.profile
            , hops = List.reverse final.hops
            , findings = List.sortBy (.severity >> severityRank >> negate) (dedupe final.findings)
            , jar = final.jar
            }
    in
    List.map runProfile scenario.configs


{-| The same problem on ten requests is one problem. Keep the first sighting.
-}
dedupe : List Finding -> List Finding
dedupe newestFirst =
    let
        add finding ( seen, kept ) =
            let
                key =
                    finding.code ++ " " ++ finding.cookie
            in
            if Set.member key seen then
                ( seen, kept )

            else
                ( Set.insert key seen, finding :: kept )
    in
    List.reverse (Tuple.second (List.foldr add ( Set.empty, [] ) newestFirst))


runStep : Config -> Suffixes -> ( Int, Step ) -> Progress -> Progress
runStep config suffixes ( index, step ) progress =
    let
        walk hopIndex earlier hops state =
            case hops of
                [] ->
                    state

                hop :: rest ->
                    let
                        label =
                            String.fromInt (index + 1)
                                ++ (if hopIndex == 0 then
                                        ""

                                    else
                                        "." ++ String.fromInt hopIndex
                                   )
                                ++ " "
                                ++ step.label

                        context =
                            { kind = step.kind
                            , method = hop.method
                            , url = hop.url
                            , earlierHops = earlier
                            , initiator = step.initiator
                            , page = step.page
                            , frames = step.frames
                            , credentials = step.credentials
                            , now = state.now
                            }
                    in
                    walk (hopIndex + 1) (hop.url :: earlier) rest (runHop config suffixes label context hop state)
    in
    walk 0 [] step.hops { progress | now = progress.now + step.after }


{-| The request goes out first and its response is stored after. A document.cookie
step is the other way round: write, then read back what the script can see.
-}
runHop : Config -> Suffixes -> String -> Context -> Hop -> Progress -> Progress
runHop config suffixes label context hop state =
    let
        fresh =
            purgeExpired context.now label state.jar

        storeAll jar =
            List.foldl
                (\header ( current, done ) ->
                    let
                        ( next, result ) =
                            storeCookie config suffixes context label header current
                    in
                    ( next, done ++ [ result ] )
                )
                ( jar, [] )
                hop.setCookies

        ( after, retrieval, results ) =
            if context.kind == ScriptAccess then
                let
                    ( written, done ) =
                        storeAll fresh

                    ( read, visible ) =
                        retrieve config suffixes context written
                in
                ( read, visible, done )

            else
                let
                    ( read, sending ) =
                        retrieve config suffixes context fresh

                    ( written, done ) =
                        storeAll read
                in
                ( written, sending, done )

        expectation =
            Maybe.withDefault hop.expect (Dict.get config.profile hop.expectIn)

        ( checked, failures ) =
            checkExpectation config suffixes context expectation retrieval after

        report =
            { label = label
            , time = context.now
            , kind = context.kind
            , method = context.method
            , url = urlText context.url
            , sameSite = isSameSiteRequest config suffixes context
            , thirdParty = isThirdParty config suffixes context
            , retrieval = retrieval
            , results = results
            , checked = checked
            , failures = failures
            }

        found =
            sendFindings config label context retrieval ++ storeFindings label context results after
    in
    { state
        | jar = after
        , hops = report :: state.hops
        , findings = List.reverse found ++ state.findings
    }



-- EXPECTATIONS


{-| Stored cookies count for an expectation when this request could reach them: they
cover the host and sit in a jar this context is allowed to use.
-}
checkExpectation : Config -> Suffixes -> Context -> Expectation -> Retrieval -> Jar -> ( Int, List String )
checkExpectation config suffixes context expectation retrieval jar =
    let
        sentNames =
            List.map (.cookie >> .name) retrieval.sent

        thirdParty =
            isThirdParty config suffixes context

        key =
            partitionKey config suffixes context

        reachable name =
            jarCookies jar
                |> List.filter
                    (\c ->
                        c.name
                            == name
                            && coversHost context.url.host c
                            && partitionProblem config thirdParty key c
                            == Nothing
                    )

        history name fallback =
            case lastLog name jar of
                Just entry ->
                    "step " ++ entry.at ++ ": " ++ entry.text

                Nothing ->
                    fallback

        wantSent name =
            if List.member name sentNames then
                Nothing

            else
                Just
                    ("expected "
                        ++ displayName name
                        ++ " to be sent, but "
                        ++ (case List.filter (\( c, _ ) -> c.name == name) retrieval.withheld of
                                [] ->
                                    "there was no such cookie for this site (" ++ history name "no step has set it" ++ ")"

                                held ->
                                    String.join ", and "
                                        (List.map (\( _, reasons ) -> String.join " and " (List.map withheldText reasons)) held)
                           )
                    )

        wantNotSent name =
            case List.filter (\s -> s.cookie.name == name) retrieval.sent of
                [] ->
                    Nothing

                s :: _ ->
                    Just ("expected " ++ displayName name ++ " to stay home, but it was sent (" ++ identityText s.cookie ++ ", set in step " ++ s.cookie.setAt ++ ")")

        wantStored name =
            if List.isEmpty (reachable name) then
                Just ("expected " ++ displayName name ++ " to be stored, but it is not (" ++ history name "no step has set it" ++ ")")

            else
                Nothing

        wantNotStored name =
            case reachable name of
                [] ->
                    Nothing

                c :: _ ->
                    Just ("expected " ++ displayName name ++ " to be gone, but it is still there (" ++ identityText c ++ ", set in step " ++ c.setAt ++ ")")

        listNames names =
            if List.isEmpty names then
                "nothing"

            else
                String.join ", " (List.map displayName names)

        exactly =
            case expectation.sentExactly of
                Just names ->
                    [ when (names /= sentNames)
                        ("expected exactly " ++ listNames names ++ " to be sent, got " ++ listNames sentNames)
                    ]

                Nothing ->
                    []

        outcomes =
            List.map wantSent expectation.sent
                ++ List.map wantNotSent expectation.notSent
                ++ List.map wantStored expectation.stored
                ++ List.map wantNotStored expectation.notStored
                ++ exactly
    in
    ( List.length outcomes, List.filterMap identity outcomes )



-- FINDINGS


severityRank : Severity -> Int
severityRank severity =
    case severity of
        High ->
            3

        Medium ->
            2

        Low ->
            1


severityText : Severity -> String
severityText severity =
    case severity of
        High ->
            "high"

        Medium ->
            "medium"

        Low ->
            "low"


sendFindings : Config -> String -> Context -> Retrieval -> List Finding
sendFindings config label context retrieval =
    let
        cookies =
            List.map .cookie retrieval.sent

        names =
            Set.toList (Set.fromList (List.map .name cookies))

        duplicates =
            List.filterMap
                (\name ->
                    case List.filter (\c -> c.name == name) cookies of
                        first :: second :: rest ->
                            Just (duplicateFinding label context (first :: second :: rest) name)

                        _ ->
                            Nothing
                )
                names

        grace =
            retrieval.sent
                |> List.filter .viaGrace
                |> List.map
                    (\s ->
                        { severity = Medium
                        , code = "lax-post-grace"
                        , cookie = s.cookie.name
                        , at = label
                        , message =
                            displayName s.cookie.name
                                ++ " reached this cross-site "
                                ++ context.method
                                ++ " only because it is less than "
                                ++ durationText config.laxPostGraceSeconds
                                ++ " old. A slower user loses it."
                        , fix = "Set SameSite=None; Secure on this cookie, or have the other site return with a GET redirect."
                        }
                    )

        size =
            utf8Length (cookieHeader retrieval.sent)

        oversize =
            when (context.kind /= ScriptAccess && size > config.maxHeaderBytes)
                { severity = High
                , code = "header-too-large"
                , cookie = context.url.host
                , at = label
                , message = "The Cookie header is " ++ String.fromInt size ++ " bytes, over the limit of " ++ String.fromInt config.maxHeaderBytes ++ ". Many servers answer 400 or 431."
                , fix = "Move state to the server, or give large cookies a narrower Path or Domain."
                }
    in
    duplicates ++ grace ++ maybeToList oversize


duplicateFinding : String -> Context -> List Cookie -> String -> Finding
duplicateFinding label context cookies name =
    let
        foreign =
            List.filter (\c -> c.setBy /= context.url.host) cookies

        own =
            List.filter (\c -> c.setBy == context.url.host) cookies

        copies =
            String.join " | " (List.map (\c -> identityText c ++ ", set by " ++ c.setBy) cookies)
    in
    if not (List.isEmpty foreign) && not (List.isEmpty own) then
        { severity = High
        , code = "cookie-tossing"
        , cookie = name
        , at = label
        , message = "Another host planted a second " ++ displayName name ++ " next to the one set by " ++ context.url.host ++ ". The server receives both and cannot tell which is its own. Copies in header order: " ++ copies
        , fix = "Rename the cookie with the __Host- prefix. No other host can set or shadow a __Host- cookie."
        }

    else
        { severity = Medium
        , code = "duplicate-name"
        , cookie = name
        , at = label
        , message = "Two cookies named " ++ displayName name ++ " go out together. Frameworks disagree on whether the first or the last one wins. Copies in header order: " ++ copies
        , fix = "Pick one Domain and Path and expire the other copy with its own Domain and Path."
        }


{-| Look at a response as a whole. Servers often send several deletions to be safe,
so a miss only counts when a live copy survived that this response did not set.
-}
storeFindings : String -> Context -> List SetResult -> Jar -> List Finding
storeFindings label context results jar =
    let
        setHere cookie =
            List.any
                (\result ->
                    case result.outcome of
                        Stored c ->
                            sameIdentity c cookie

                        Replaced c ->
                            sameIdentity c cookie

                        _ ->
                            False
                )
                results

        survivors name =
            List.filter (\c -> c.name == name && coversHost context.url.host c && not (setHere c)) (jarCookies jar)

        failedDeletion result =
            if not result.isDeletion then
                Nothing

            else
                case ( result.outcome, survivors result.name ) of
                    ( DeletedNothing attempt, live :: _ ) ->
                        Just
                            { severity = High
                            , code = "deletion-missed"
                            , cookie = result.name
                            , at = label
                            , message = "This response tried to delete " ++ displayName result.name ++ " and the browser kept it. " ++ String.join " " (identityDifferences attempt live)
                            , fix = deletionFix context live
                            }

                    ( Rejected reasons, live :: _ ) ->
                        Just
                            { severity = High
                            , code = "deletion-rejected"
                            , cookie = result.name
                            , at = label
                            , message = "The browser refused the line that should delete " ++ displayName result.name ++ ": " ++ String.join "; " (List.map rejectText reasons) ++ "."
                            , fix = deletionFix context live
                            }

                    _ ->
                        Nothing

        joined result =
            when result.joined
                { severity = High
                , code = "joined-set-cookie"
                , cookie = result.name
                , at = label
                , message = "This Set-Cookie line looks like two cookies joined with a comma. The browser reads one cookie and drops the rest."
                , fix = "Send one Set-Cookie header per cookie. Look for a proxy or framework that merges headers, and use getSetCookie() when copying them in JavaScript."
                }
    in
    List.filterMap failedDeletion results ++ List.filterMap joined results


deletionFix : Context -> Cookie -> String
deletionFix context live =
    (if context.kind == ScriptAccess && live.httpOnly then
        "Only a server response can remove it. Send Set-Cookie: "

     else
        "Send Set-Cookie: "
    )
        ++ deletionHeader live
        ++ (case live.partition of
                Just key ->
                    " from a page in the partition of " ++ partitionText key

                Nothing ->
                    ""
           )


identityDifferences : Cookie -> Cookie -> List String
identityDifferences attempt live =
    let
        scope cookie =
            if cookie.hostOnly then
                "host-only on " ++ cookie.domain

            else
                "Domain=" ++ cookie.domain

        partition cookie =
            case cookie.partition of
                Just key ->
                    "the partition of " ++ partitionText key

                Nothing ->
                    "the unpartitioned jar"
    in
    List.filterMap identity
        [ when (scope attempt /= scope live)
            ("The live cookie is " ++ scope live ++ " and the deletion was " ++ scope attempt ++ ".")
        , when (attempt.path /= live.path)
            ("The live cookie has Path=" ++ clip live.path ++ " and the deletion used Path=" ++ clip attempt.path ++ ".")
        , when (attempt.partition /= live.partition)
            ("The live cookie is in " ++ partition live ++ " and the deletion ran in " ++ partition attempt ++ ".")
        ]



-- VERDICT AND OUTPUT


{-| True when every expectation held and no finding reached the `failOn` level.
-}
passes : Scenario -> List ProfileReport -> Bool
passes scenario reports =
    let
        tolerable finding =
            case scenario.failOn of
                Just level ->
                    severityRank finding.severity < severityRank level

                Nothing ->
                    True

        clean report =
            List.all (.failures >> List.isEmpty) report.hops && List.all tolerable report.findings
    in
    List.all clean reports


{-| Requests where the selected browsers disagree about what is sent.
-}
differences : List ProfileReport -> List String
differences reports =
    let
        rows =
            List.concatMap
                (\report ->
                    List.map
                        (\hop -> ( hop.label, report.profile, List.map (.cookie >> .name) hop.retrieval.sent ))
                        report.hops
                )
                reports

        labels =
            case reports of
                first :: _ ->
                    List.map .label first.hops

                [] ->
                    []

        forLabel label =
            let
                here =
                    List.filterMap
                        (\( l, profile, names ) -> when (l == label) ( profile, names ))
                        rows

                all =
                    Set.toList (Set.fromList (List.concatMap Tuple.second here))

                compareName name =
                    let
                        ( with, without ) =
                            List.partition (\( _, names ) -> List.member name names) here

                        profilesOf =
                            String.join ", " << List.map Tuple.first
                    in
                    when (not (List.isEmpty without))
                        ("step " ++ label ++ ": " ++ displayName name ++ " is sent in " ++ profilesOf with ++ " and not in " ++ profilesOf without)
            in
            List.filterMap compareName all
    in
    List.concatMap forLabel labels


outcomeText : SetResult -> String
outcomeText result =
    case result.outcome of
        Stored cookie ->
            "stored, " ++ identityText cookie ++ lifetimeText cookie

        Replaced cookie ->
            "replaced, " ++ identityText cookie ++ lifetimeText cookie

        Deleted cookie ->
            "deleted, " ++ identityText cookie

        DeletedNothing cookie ->
            "deleted nothing, no cookie is " ++ identityText cookie

        Rejected reasons ->
            "REJECTED, " ++ String.join "; " (List.map rejectText reasons)


lifetimeText : Cookie -> String
lifetimeText cookie =
    case cookie.expires of
        Just at ->
            ", until " ++ formatDate at

        Nothing ->
            ", session"


{-| Plain text for people. Cookie values are never printed.
-}
renderReport : Scenario -> List ProfileReport -> String
renderReport scenario reports =
    let
        renderProfile report =
            let
                checked =
                    List.sum (List.map .checked report.hops)

                failed =
                    List.sum (List.map (.failures >> List.length) report.hops)
            in
            ("== " ++ report.profile ++ ": " ++ String.fromInt (checked - failed) ++ " of " ++ String.fromInt checked ++ " expectations met, " ++ plural (List.length report.findings) "finding" ++ " ==")
                :: List.concatMap renderHop report.hops
                ++ List.concatMap renderFinding report.findings
                ++ [ "" ]

        renderHop hop =
            [ ""
            , "[" ++ hop.label ++ "] " ++ formatDate hop.time
            , "  "
                ++ (if hop.kind == ScriptAccess then
                        "document.cookie on "

                    else
                        hop.method ++ " "
                   )
                ++ hop.url
            , "  "
                ++ kindText hop.kind
                ++ (if hop.sameSite then
                        ", same-site"

                    else
                        ", cross-site"
                   )
                ++ (if hop.thirdParty then
                        ", third party"

                    else
                        ""
                   )
            , "  sent: "
                ++ (if List.isEmpty hop.retrieval.sent then
                        "nothing"

                    else
                        String.join ", " (List.map (.cookie >> .name >> displayName) hop.retrieval.sent)
                   )
            ]
                ++ List.map
                    (\( cookie, reasons ) ->
                        "  withheld " ++ displayName cookie.name ++ ": " ++ String.join "; " (List.map withheldText reasons)
                    )
                    hop.retrieval.withheld
                ++ List.concatMap
                    (\result ->
                        ("  set " ++ displayName result.name ++ ": " ++ outcomeText result)
                            :: List.map (\note -> "    note: " ++ note) result.notes
                    )
                    hop.results
                ++ List.map (\text -> "  FAIL " ++ text) hop.failures

        renderFinding finding =
            [ ""
            , String.toUpper (severityText finding.severity) ++ " " ++ finding.code ++ " in step " ++ finding.at
            , "  " ++ finding.message
            , "  Fix: " ++ finding.fix
            ]

        disagreement =
            case differences reports of
                [] ->
                    []

                lines ->
                    "== browser differences ==" :: List.map (\line -> "  " ++ line) lines ++ [ "" ]

        verdict =
            if passes scenario reports then
                "PASS"

            else
                "FAIL"
    in
    String.join "\n" (List.concatMap renderProfile reports ++ disagreement ++ [ verdict ])


{-| JSON for machines. The `code` strings are stable, the texts may change.
-}
encodeReport : Scenario -> List ProfileReport -> E.Value
encodeReport scenario reports =
    let
        encodeReason toCode toText reason =
            E.object [ ( "code", E.string (toCode reason) ), ( "text", E.string (toText reason) ) ]

        encodeWithheld ( cookie, reasons ) =
            E.object
                [ ( "name", E.string cookie.name )
                , ( "reasons", E.list (encodeReason withheldCode withheldText) reasons )
                ]

        encodeResult result =
            E.object
                [ ( "name", E.string result.name )
                , ( "outcome"
                  , E.string
                        (case result.outcome of
                            Stored _ ->
                                "stored"

                            Replaced _ ->
                                "replaced"

                            Deleted _ ->
                                "deleted"

                            DeletedNothing _ ->
                                "deleted-nothing"

                            Rejected _ ->
                                "rejected"
                        )
                  )
                , ( "reasons"
                  , E.list (encodeReason rejectCode rejectText)
                        (case result.outcome of
                            Rejected reasons ->
                                reasons

                            _ ->
                                []
                        )
                  )
                , ( "notes", E.list E.string result.notes )
                ]

        encodeHop hop =
            E.object
                [ ( "step", E.string hop.label )
                , ( "time", E.int hop.time )
                , ( "kind", E.string (kindText hop.kind) )
                , ( "method", E.string hop.method )
                , ( "url", E.string hop.url )
                , ( "sameSite", E.bool hop.sameSite )
                , ( "thirdParty", E.bool hop.thirdParty )
                , ( "sent", E.list (.cookie >> .name >> E.string) hop.retrieval.sent )
                , ( "withheld", E.list encodeWithheld hop.retrieval.withheld )
                , ( "setCookie", E.list encodeResult hop.results )
                , ( "failures", E.list E.string hop.failures )
                ]

        encodeFinding finding =
            E.object
                [ ( "severity", E.string (severityText finding.severity) )
                , ( "code", E.string finding.code )
                , ( "cookie", E.string finding.cookie )
                , ( "step", E.string finding.at )
                , ( "message", E.string finding.message )
                , ( "fix", E.string finding.fix )
                ]

        encodeProfile report =
            E.object
                [ ( "profile", E.string report.profile )
                , ( "hops", E.list encodeHop report.hops )
                , ( "findings", E.list encodeFinding report.findings )
                ]
    in
    E.object
        [ ( "pass", E.bool (passes scenario reports) )
        , ( "profiles", E.list encodeProfile reports )
        , ( "differences", E.list E.string (differences reports) )
        ]



-- DECODER HELPERS


andMap : Decoder a -> Decoder (a -> b) -> Decoder b
andMap =
    D.map2 (|>)


field : String -> Decoder a -> a -> Decoder (a -> b) -> Decoder b
field name decoder fallback =
    andMap (withDefault name decoder fallback)


{-| Only a missing field falls back. A present field with a bad value stays an error,
unlike the usual `oneOf [ field, succeed ]`.
-}
withDefault : String -> Decoder a -> a -> Decoder a
withDefault name decoder fallback =
    D.keyValuePairs D.value
        |> D.andThen
            (\pairs ->
                if List.any (\( key, _ ) -> key == name) pairs then
                    D.field name decoder

                else
                    D.succeed fallback
            )


strictObject : List String -> Decoder a -> Decoder a
strictObject allowed decoder =
    D.keyValuePairs D.value
        |> D.andThen
            (\pairs ->
                case List.filter (\( key, _ ) -> not (List.member key allowed)) pairs of
                    ( key, _ ) :: _ ->
                        D.fail ("unknown field " ++ key ++ ", expected one of " ++ String.join ", " allowed)

                    [] ->
                        decoder
            )


oneOrMany : Decoder (List String)
oneOrMany =
    D.oneOf [ D.map List.singleton D.string, D.list D.string ]


choice : String -> List ( String, a ) -> Decoder a
choice name options =
    D.string
        |> D.andThen
            (\text ->
                case List.filter (\( key, _ ) -> key == text) options of
                    ( _, value ) :: _ ->
                        D.succeed value

                    [] ->
                        D.fail (name ++ " must be one of " ++ String.join ", " (List.map Tuple.first options))
            )


choiceInt : List Int -> Decoder Int
choiceInt options =
    D.int
        |> D.andThen
            (\n ->
                if List.member n options then
                    D.succeed n

                else
                    D.fail ("must be one of " ++ String.join ", " (List.map String.fromInt options))
            )


fromResult : Result String a -> Decoder a
fromResult result =
    case result of
        Ok value ->
            D.succeed value

        Err message ->
            D.fail message



-- TEXT HELPERS


when : Bool -> a -> Maybe a
when condition value =
    if condition then
        Just value

    else
        Nothing


maybeToList : Maybe a -> List a
maybeToList maybe =
    case maybe of
        Just value ->
            [ value ]

        Nothing ->
            []


plural : Int -> String -> String
plural n noun =
    String.fromInt n
        ++ " "
        ++ noun
        ++ (if n == 1 then
                ""

            else
                "s"
           )


{-| Split before the first character that matches.
-}
splitWhere : (Char -> Bool) -> String -> ( String, String )
splitWhere stop text =
    let
        find index rest =
            case String.uncons rest of
                Just ( c, tail ) ->
                    if stop c then
                        index

                    else
                        find (index + String.length (String.fromChar c)) tail

                Nothing ->
                    index

        at =
            find 0 text
    in
    ( String.left at text, String.dropLeft at text )


splitAll : (Char -> Bool) -> String -> List String
splitAll stop text =
    String.split " "
        (String.map
            (\c ->
                if stop c then
                    ' '

                else
                    c
            )
            text
        )


leadingDigits : String -> String
leadingDigits text =
    Tuple.first (splitWhere (not << Char.isDigit) text)


trimBlank : String -> String
trimBlank text =
    let
        isBlank c =
            c == ' ' || c == '\t'
    in
    if String.any (\c -> c /= ' ' && c /= '\t') text then
        dropWhile isBlank text
            |> String.reverse
            |> dropWhile isBlank
            |> String.reverse

    else
        ""


dropWhile : (Char -> Bool) -> String -> String
dropWhile test text =
    Tuple.second (splitWhere (not << test) text)


{-| Quote input in a message. It is cut at the first equals sign, because in a comma
joined header the text after that is the value of another cookie.
-}
clip : String -> String
clip text =
    let
        shown =
            String.left 60 (Tuple.first (splitWhere (\c -> c == '=') text))
    in
    if shown == text then
        text

    else
        shown ++ "..."


isForbiddenControl : Char -> Bool
isForbiddenControl c =
    let
        code =
            Char.toCode c
    in
    code <= 0x08 || (code >= 0x0A && code <= 0x1F) || code == 0x7F


utf8Length : String -> Int
utf8Length =
    String.foldl
        (\c total ->
            let
                code =
                    Char.toCode c
            in
            total
                + (if code < 0x80 then
                    1

                   else if code < 0x0800 then
                    2

                   else if code < 0x00010000 then
                    3

                   else
                    4
                  )
        )
        0
