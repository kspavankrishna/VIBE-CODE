#import <Foundation/Foundation.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifndef __has_feature
#define __has_feature(x) 0
#endif

#if __has_feature(objc_arc)
#define ULM_AR(x) (x)
#else
#define ULM_AR(x) [(x) autorelease]
#endif

static NSString *const kULMVersion = @"1.0.0";
static const NSUInteger kULMMaxFileBytes = 128 * 1024;
static const NSUInteger kULMInclusionBudget = 20000;
static const NSUInteger kULMMaxShadowComponents = 400;
static const NSUInteger kULMSummaryWidth = 96;

enum { ULMSeverityError = 0, ULMSeverityWarning = 1, ULMSeverityNote = 2 };
enum { ULMExitClean = 0, ULMExitFailed = 1, ULMExitUsage = 2 };

enum { ULMTokLiteral = 0, ULMTokAny = 1, ULMTokStar = 2, ULMTokClass = 3, ULMTokAlt = 4 };
enum { ULMClassAlpha = 0, ULMClassUpper, ULMClassLower, ULMClassAlnum, ULMClassDigit, ULMClassXDigit };
enum { ULMStChar = 0, ULMStAny = 1, ULMStClass = 2, ULMStSplit = 3, ULMStMatch = 4, ULMStDead = 5 };

typedef struct {
    uint8_t kind;
    uint8_t cls;
    uint32_t cp;
    int32_t out;
    int32_t out2;
} ULMState;

static NSString *const kULMLanguageCodes =
    @"aa ab ae af ak am an ar as av ay az ba be bg bh bi bm bn bo br bs ca ce ch co cr cs cu cv cy da de dv dz "
    @"ee el en eo es et eu fa ff fi fj fo fr fy ga gd gl gn gu gv ha he hi ho hr ht hu hy hz ia id ie ig ii ik "
    @"io is it iu ja jv ka kg ki kj kk kl km kn ko kr ks ku kv kw ky la lb lg li ln lo lt lu lv mg mh mi mk ml "
    @"mn mr ms mt my na nb nd ne ng nl nn no nr nv ny oc oj om or os pa pi pl ps pt qu rm rn ro ru rw sa sc sd "
    @"se sg si sk sl sm sn so sq sr ss st su sv sw ta te tg th ti tk tl tn to tr ts tt tw ty ug uk ur uz ve vi "
    @"vo wa wo xh yi yo za zh zu";

static NSString *const kULMRegionCodes =
    @"AD AE AF AG AI AL AM AO AQ AR AS AT AU AW AX AZ BA BB BD BE BF BG BH BI BJ BL BM BN BO BQ BR BS BT BV BW "
    @"BY BZ CA CC CD CF CG CH CI CK CL CM CN CO CR CU CV CW CX CY CZ DE DJ DK DM DO DZ EC EE EG EH ER ES ET FI "
    @"FJ FK FM FO FR GA GB GD GE GF GG GH GI GL GM GN GP GQ GR GS GT GU GW GY HK HM HN HR HT HU ID IE IL IM IN "
    @"IO IQ IR IS IT JE JM JO JP KE KG KH KI KM KN KP KR KW KY KZ LA LB LC LI LK LR LS LT LU LV LY MA MC MD ME "
    @"MF MG MH MK ML MM MN MO MP MQ MR MS MT MU MV MW MX MY MZ NA NC NE NF NG NI NL NO NP NR NU NZ OM PA PE PF "
    @"PG PH PK PL PM PN PR PS PT PW PY QA RE RO RS RU RW SA SB SC SD SE SG SH SI SJ SK SL SM SN SO SR SS ST SV "
    @"SX SY SZ TC TD TF TG TH TJ TK TL TM TN TO TR TT TV TW TZ UA UG UM US UY UZ VA VC VE VG VI VN VU WF WS YE "
    @"YT ZA ZM ZW";

#pragma mark - Text helpers

static void ULMOut(NSString *s) {
    fputs([s UTF8String], stdout);
    fputc('\n', stdout);
}

static void ULMErr(NSString *s) {
    fputs([s UTF8String], stderr);
    fputc('\n', stderr);
}

static NSData *ULMCodePoints(NSString *s) {
    NSUInteger len = [s length];
    NSMutableData *d = [NSMutableData dataWithCapacity:len * sizeof(uint32_t)];
    for (NSUInteger i = 0; i < len; i++) {
        uint32_t cp = [s characterAtIndex:i];
        if (cp >= 0xD800 && cp <= 0xDBFF && i + 1 < len) {
            uint32_t lo = [s characterAtIndex:i + 1];
            if (lo >= 0xDC00 && lo <= 0xDFFF) {
                cp = 0x10000 + ((cp - 0xD800) << 10) + (lo - 0xDC00);
                i++;
            }
        }
        [d appendBytes:&cp length:sizeof(cp)];
    }
    return d;
}

static NSString *ULMStringFromCodePoint(uint32_t cp) {
    if (cp < 0x10000) {
        unichar c = (unichar)cp;
        return [NSString stringWithCharacters:&c length:1];
    }
    unichar pair[2];
    cp -= 0x10000;
    pair[0] = (unichar)(0xD800 + (cp >> 10));
    pair[1] = (unichar)(0xDC00 + (cp & 0x3FF));
    return [NSString stringWithCharacters:pair length:2];
}

static uint32_t ULMFold(uint32_t cp) {
    if (cp < 0x80) {
        return (cp >= 'A' && cp <= 'Z') ? cp + 32 : cp;
    }
    NSString *lower = [ULMStringFromCodePoint(cp) lowercaseString];
    NSData *d = ULMCodePoints(lower);
    if ([d length] == sizeof(uint32_t)) {
        return *(const uint32_t *)[d bytes];
    }
    return cp;
}

static BOOL ULMClassHas(uint8_t cls, uint32_t cp, BOOL caseInsensitive) {
    BOOL upper = cp >= 'A' && cp <= 'Z';
    BOOL lower = cp >= 'a' && cp <= 'z';
    BOOL digit = cp >= '0' && cp <= '9';
    switch (cls) {
        case ULMClassAlpha: return upper || lower;
        case ULMClassUpper: return caseInsensitive ? (upper || lower) : upper;
        case ULMClassLower: return caseInsensitive ? (upper || lower) : lower;
        case ULMClassAlnum: return upper || lower || digit;
        case ULMClassDigit: return digit;
        case ULMClassXDigit: return digit || (cp >= 'A' && cp <= 'F') || (cp >= 'a' && cp <= 'f');
        default: return NO;
    }
}

static int ULMHexValue(unichar c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
}

static NSString *ULMPercentDecode(NSString *s, BOOL *clean) {
    if (clean) *clean = YES;
    if ([s rangeOfString:@"%"].location == NSNotFound) return s;
    NSData *utf8 = [s dataUsingEncoding:NSUTF8StringEncoding];
    const uint8_t *b = [utf8 bytes];
    NSUInteger n = [utf8 length];
    NSMutableData *out = [NSMutableData dataWithCapacity:n];
    for (NSUInteger i = 0; i < n; i++) {
        if (b[i] == '%') {
            int hi = (i + 1 < n) ? ULMHexValue(b[i + 1]) : -1;
            int lo = (i + 2 < n) ? ULMHexValue(b[i + 2]) : -1;
            if (hi >= 0 && lo >= 0) {
                uint8_t v = (uint8_t)(hi * 16 + lo);
                [out appendBytes:&v length:1];
                i += 2;
                continue;
            }
            if (clean) *clean = NO;
        }
        [out appendBytes:&b[i] length:1];
    }
    NSString *decoded = ULM_AR([[NSString alloc] initWithData:out encoding:NSUTF8StringEncoding]);
    if (decoded == nil) {
        if (clean) *clean = NO;
        return s;
    }
    return decoded;
}

static NSNumber *ULMYes(void) {
    return [NSNumber numberWithBool:YES];
}

static NSNumber *ULMNo(void) {
    return [NSNumber numberWithBool:NO];
}

static BOOL ULMIsBool(id v) {
    return [v isKindOfClass:[[NSNumber numberWithBool:YES] class]];
}

static NSString *ULMTruncate(NSString *s, NSUInteger width) {
    if ([s length] <= width) return s;
    return [[s substringToIndex:width - 3] stringByAppendingString:@"..."];
}

#pragma mark - JSON writer

static void ULMJSONString(NSMutableString *out, NSString *s) {
    [out appendString:@"\""];
    NSUInteger len = [s length];
    for (NSUInteger i = 0; i < len; i++) {
        unichar c = [s characterAtIndex:i];
        switch (c) {
            case '"': [out appendString:@"\\\""]; break;
            case '\\': [out appendString:@"\\\\"]; break;
            case '\n': [out appendString:@"\\n"]; break;
            case '\r': [out appendString:@"\\r"]; break;
            case '\t': [out appendString:@"\\t"]; break;
            default:
                if (c < 0x20) {
                    [out appendFormat:@"\\u%04x", c];
                } else {
                    [out appendString:[NSString stringWithCharacters:&c length:1]];
                }
        }
    }
    [out appendString:@"\""];
}

static void ULMJSONAppend(NSMutableString *out, id v, NSUInteger indent, BOOL pretty) {
    NSString *pad = pretty ? [@"" stringByPaddingToLength:(indent + 1) * 2 withString:@" " startingAtIndex:0] : @"";
    NSString *closePad = pretty ? [@"" stringByPaddingToLength:indent * 2 withString:@" " startingAtIndex:0] : @"";
    NSString *newline = pretty ? @"\n" : @"";
    if (v == nil || v == [NSNull null]) {
        [out appendString:@"null"];
    } else if ([v isKindOfClass:[NSString class]]) {
        ULMJSONString(out, v);
    } else if (ULMIsBool(v)) {
        [out appendString:[v boolValue] ? @"true" : @"false"];
    } else if ([v isKindOfClass:[NSNumber class]]) {
        [out appendString:[v stringValue]];
    } else if ([v isKindOfClass:[NSArray class]]) {
        NSArray *a = v;
        if ([a count] == 0) {
            [out appendString:@"[]"];
            return;
        }
        [out appendString:@"["];
        for (NSUInteger i = 0; i < [a count]; i++) {
            [out appendString:(i == 0) ? newline : [@"," stringByAppendingString:newline]];
            [out appendString:pad];
            ULMJSONAppend(out, [a objectAtIndex:i], indent + 1, pretty);
        }
        [out appendFormat:@"%@%@]", newline, closePad];
    } else if ([v isKindOfClass:[NSDictionary class]]) {
        NSDictionary *d = v;
        NSArray *keys = [[d allKeys] sortedArrayUsingSelector:@selector(compare:)];
        if ([keys count] == 0) {
            [out appendString:@"{}"];
            return;
        }
        [out appendString:@"{"];
        for (NSUInteger i = 0; i < [keys count]; i++) {
            NSString *k = [keys objectAtIndex:i];
            [out appendString:(i == 0) ? newline : [@"," stringByAppendingString:newline]];
            [out appendString:pad];
            ULMJSONString(out, [k description]);
            [out appendString:pretty ? @": " : @":"];
            ULMJSONAppend(out, [d objectForKey:k], indent + 1, pretty);
        }
        [out appendFormat:@"%@%@}", newline, closePad];
    } else {
        ULMJSONString(out, [v description]);
    }
}

static NSString *ULMCompactJSON(id v) {
    NSMutableString *s = [NSMutableString string];
    ULMJSONAppend(s, v, 0, NO);
    return s;
}

#pragma mark - Pattern tokens

@interface ULMToken : NSObject {
    int _kind;
    uint32_t _cp;
    uint8_t _cls;
    NSArray *_alternatives;
}
@property (nonatomic, assign) int kind;
@property (nonatomic, assign) uint32_t cp;
@property (nonatomic, assign) uint8_t cls;
@property (nonatomic, strong) NSArray *alternatives;
+ (ULMToken *)tokenWithKind:(int)kind;
@end

@implementation ULMToken
@synthesize kind = _kind;
@synthesize cp = _cp;
@synthesize cls = _cls;
@synthesize alternatives = _alternatives;
+ (ULMToken *)tokenWithKind:(int)kind {
    ULMToken *t = ULM_AR([[ULMToken alloc] init]);
    t.kind = kind;
    return t;
}
@end

static NSArray *ULMLiteralTokens(NSString *s) {
    NSData *cps = ULMCodePoints(s);
    const uint32_t *p = [cps bytes];
    NSUInteger n = [cps length] / sizeof(uint32_t);
    NSMutableArray *out = [NSMutableArray arrayWithCapacity:n];
    for (NSUInteger i = 0; i < n; i++) {
        ULMToken *t = [ULMToken tokenWithKind:ULMTokLiteral];
        t.cp = p[i];
        [out addObject:t];
    }
    return out;
}

static ULMToken *ULMClassToken(uint8_t cls) {
    ULMToken *t = [ULMToken tokenWithKind:ULMTokClass];
    t.cls = cls;
    return t;
}

static ULMToken *ULMBuiltinToken(NSString *name) {
    static NSDictionary *classes = nil;
    if (classes == nil) {
        classes = [@{
            @"alpha": @(ULMClassAlpha), @"upper": @(ULMClassUpper), @"lower": @(ULMClassLower),
            @"alnum": @(ULMClassAlnum), @"digit": @(ULMClassDigit), @"xdigit": @(ULMClassXDigit)
        } copy];
    }
    NSNumber *cls = [classes objectForKey:name];
    if (cls != nil) return ULMClassToken((uint8_t)[cls intValue]);
    if ([name isEqualToString:@"lang"] || [name isEqualToString:@"region"]) {
        BOOL lang = [name isEqualToString:@"lang"];
        NSArray *codes = [(lang ? kULMLanguageCodes : kULMRegionCodes) componentsSeparatedByString:@" "];
        NSMutableArray *alts = [NSMutableArray arrayWithCapacity:[codes count] + 1];
        for (NSString *code in codes) [alts addObject:ULMLiteralTokens(code)];
        if (lang) {
            [alts addObject:@[ULMClassToken(ULMClassLower), ULMClassToken(ULMClassLower), ULMClassToken(ULMClassLower)]];
        }
        ULMToken *t = [ULMToken tokenWithKind:ULMTokAlt];
        t.alternatives = alts;
        return t;
    }
    return nil;
}

static BOOL ULMIsBuiltinName(NSString *name) {
    return ULMBuiltinToken(name) != nil;
}

static NSArray *ULMTokenize(NSString *pattern, NSDictionary *variables, BOOL allowVariables, NSString **error) {
    NSData *cps = ULMCodePoints(pattern);
    const uint32_t *p = [cps bytes];
    NSUInteger n = [cps length] / sizeof(uint32_t);
    NSMutableArray *out = [NSMutableArray array];
    for (NSUInteger i = 0; i < n; i++) {
        uint32_t c = p[i];
        if (c == '*') {
            ULMToken *last = [out lastObject];
            if (last == nil || last.kind != ULMTokStar) [out addObject:[ULMToken tokenWithKind:ULMTokStar]];
            continue;
        }
        if (c == '?') {
            [out addObject:[ULMToken tokenWithKind:ULMTokAny]];
            continue;
        }
        if (c == '$' && i + 1 < n && p[i + 1] == '(') {
            NSUInteger close = i + 2;
            while (close < n && p[close] != ')') close++;
            if (close >= n) {
                if (error) *error = @"substitution variable opened with $( is never closed";
                return nil;
            }
            NSMutableString *name = [NSMutableString string];
            for (NSUInteger k = i + 2; k < close; k++) [name appendString:ULMStringFromCodePoint(p[k])];
            if (!allowVariables) {
                if (error) *error = [NSString stringWithFormat:@"value references $(%@) but variables cannot nest", name];
                return nil;
            }
            ULMToken *builtin = ULMBuiltinToken(name);
            if (builtin != nil) {
                [out addObject:builtin];
            } else {
                id values = [variables objectForKey:name];
                if (![values isKindOfClass:[NSArray class]]) {
                    if (error) *error = [NSString stringWithFormat:@"substitution variable $(%@) is not defined", name];
                    return nil;
                }
                NSMutableArray *alts = [NSMutableArray array];
                for (id value in (NSArray *)values) {
                    if (![value isKindOfClass:[NSString class]]) continue;
                    NSString *inner = nil;
                    NSArray *tokens = ULMTokenize(value, nil, NO, &inner);
                    if (tokens == nil) {
                        if (error) *error = [NSString stringWithFormat:@"$(%@): %@", name, inner];
                        return nil;
                    }
                    [alts addObject:tokens];
                }
                if ([alts count] == 0) {
                    if (error) *error = [NSString stringWithFormat:@"substitution variable $(%@) has no usable values", name];
                    return nil;
                }
                ULMToken *t = [ULMToken tokenWithKind:ULMTokAlt];
                t.alternatives = alts;
                [out addObject:t];
            }
            i = close;
            continue;
        }
        ULMToken *t = [ULMToken tokenWithKind:ULMTokLiteral];
        t.cp = c;
        [out addObject:t];
    }
    return out;
}

#pragma mark - Pattern automaton

static int32_t ULMEmit(NSMutableData *states, uint8_t kind, uint8_t cls, uint32_t cp, int32_t out, int32_t out2) {
    ULMState s;
    memset(&s, 0, sizeof(s));
    s.kind = kind;
    s.cls = cls;
    s.cp = cp;
    s.out = out;
    s.out2 = out2;
    [states appendBytes:&s length:sizeof(s)];
    return (int32_t)([states length] / sizeof(ULMState)) - 1;
}

static int32_t ULMBuildSequence(NSMutableData *states, NSArray *tokens, int32_t next, BOOL caseInsensitive) {
    for (NSInteger i = (NSInteger)[tokens count] - 1; i >= 0; i--) {
        ULMToken *t = [tokens objectAtIndex:(NSUInteger)i];
        switch (t.kind) {
            case ULMTokLiteral:
                next = ULMEmit(states, ULMStChar, 0, caseInsensitive ? ULMFold(t.cp) : t.cp, next, -1);
                break;
            case ULMTokAny:
                next = ULMEmit(states, ULMStAny, 0, 0, next, -1);
                break;
            case ULMTokClass:
                next = ULMEmit(states, ULMStClass, t.cls, 0, next, -1);
                break;
            case ULMTokStar: {
                int32_t split = ULMEmit(states, ULMStSplit, 0, 0, -1, next);
                int32_t any = ULMEmit(states, ULMStAny, 0, 0, split, -1);
                ((ULMState *)[states mutableBytes])[split].out = any;
                next = split;
                break;
            }
            case ULMTokAlt: {
                NSArray *alts = t.alternatives;
                int32_t entry = -1;
                for (NSInteger k = (NSInteger)[alts count] - 1; k >= 0; k--) {
                    int32_t branch = ULMBuildSequence(states, [alts objectAtIndex:(NSUInteger)k], next, caseInsensitive);
                    entry = (entry < 0) ? branch : ULMEmit(states, ULMStSplit, 0, 0, branch, entry);
                }
                next = (entry < 0) ? ULMEmit(states, ULMStDead, 0, 0, -1, -1) : entry;
                break;
            }
            default:
                break;
        }
    }
    return next;
}

static void ULMAddState(const ULMState *st, int32_t s, int32_t *list, int *count, uint8_t *mark) {
    while (s >= 0 && !mark[s]) {
        mark[s] = 1;
        if (st[s].kind == ULMStSplit) {
            ULMAddState(st, st[s].out, list, count, mark);
            s = st[s].out2;
            continue;
        }
        list[(*count)++] = s;
        return;
    }
}

static int ULMStep(const ULMState *st, int total, const int32_t *cur, int ncur, uint32_t cp, BOOL caseInsensitive,
                   int32_t *next, uint8_t *mark) {
    int count = 0;
    uint32_t folded = caseInsensitive ? ULMFold(cp) : cp;
    memset(mark, 0, (size_t)total);
    for (int i = 0; i < ncur; i++) {
        const ULMState *s = &st[cur[i]];
        BOOL hit = NO;
        if (s->kind == ULMStChar) hit = (s->cp == folded);
        else if (s->kind == ULMStAny) hit = YES;
        else if (s->kind == ULMStClass) hit = ULMClassHas(s->cls, cp, caseInsensitive);
        if (hit) ULMAddState(st, s->out, next, &count, mark);
    }
    return count;
}

static BOOL ULMAccepting(const ULMState *st, const int32_t *list, int count) {
    for (int i = 0; i < count; i++) {
        if (st[list[i]].kind == ULMStMatch) return YES;
    }
    return NO;
}

@interface ULMPattern : NSObject {
    NSString *_source;
    NSDictionary *_variables;
    NSArray *_tokens;
    NSMutableData *_states;
    int32_t _start;
    BOOL _caseInsensitive;
    NSString *_error;
    int _universalState;
    NSString *_witness;
}
@property (nonatomic, strong) NSString *source;
@property (nonatomic, strong) NSDictionary *variables;
@property (nonatomic, strong) NSArray *tokens;
@property (nonatomic, strong) NSMutableData *states;
@property (nonatomic, assign) int32_t start;
@property (nonatomic, assign) BOOL caseInsensitive;
@property (nonatomic, strong) NSString *error;
@property (nonatomic, assign) int universalState;
@property (nonatomic, strong) NSString *witness;
+ (ULMPattern *)patternWithString:(NSString *)source variables:(NSDictionary *)variables caseSensitive:(BOOL)cs;
- (BOOL)matches:(NSString *)input;
- (BOOL)canStartWith:(uint32_t)cp;
- (BOOL)isUniversal;
- (int)stateCount;
@end

static int ULMIncludes(ULMPattern *big, ULMPattern *small);

@implementation ULMPattern
@synthesize source = _source;
@synthesize variables = _variables;
@synthesize tokens = _tokens;
@synthesize states = _states;
@synthesize start = _start;
@synthesize caseInsensitive = _caseInsensitive;
@synthesize error = _error;
@synthesize universalState = _universalState;
@synthesize witness = _witness;

+ (ULMPattern *)patternWithString:(NSString *)source variables:(NSDictionary *)variables caseSensitive:(BOOL)cs {
    ULMPattern *p = ULM_AR([[ULMPattern alloc] init]);
    p.source = source;
    p.variables = variables;
    p.caseInsensitive = !cs;
    p.universalState = -1;
    NSString *error = nil;
    NSArray *tokens = ULMTokenize(source, variables, YES, &error);
    p.states = [NSMutableData data];
    if (tokens == nil) {
        p.error = error;
        p.tokens = @[];
        p.start = ULMEmit(p.states, ULMStDead, 0, 0, -1, -1);
        return p;
    }
    p.tokens = tokens;
    int32_t match = ULMEmit(p.states, ULMStMatch, 0, 0, -1, -1);
    p.start = ULMBuildSequence(p.states, tokens, match, p.caseInsensitive);
    return p;
}

- (int)stateCount {
    return (int)([self.states length] / sizeof(ULMState));
}

- (int)startSet:(int32_t *)list mark:(uint8_t *)mark {
    int count = 0;
    memset(mark, 0, (size_t)[self stateCount]);
    ULMAddState([self.states bytes], self.start, list, &count, mark);
    return count;
}

- (BOOL)matches:(NSString *)input {
    if (self.error != nil) return NO;
    const ULMState *st = [self.states bytes];
    int total = [self stateCount];
    NSData *cps = ULMCodePoints(input);
    const uint32_t *in = [cps bytes];
    NSUInteger n = [cps length] / sizeof(uint32_t);
    int32_t *a = malloc(sizeof(int32_t) * (size_t)total);
    int32_t *b = malloc(sizeof(int32_t) * (size_t)total);
    uint8_t *mark = malloc((size_t)total);
    int count = [self startSet:a mark:mark];
    for (NSUInteger i = 0; i < n && count > 0; i++) {
        count = ULMStep(st, total, a, count, in[i], self.caseInsensitive, b, mark);
        int32_t *swap = a;
        a = b;
        b = swap;
    }
    BOOL ok = ULMAccepting(st, a, count);
    free(a);
    free(b);
    free(mark);
    return ok;
}

- (BOOL)canStartWith:(uint32_t)cp {
    if (self.error != nil) return NO;
    int total = [self stateCount];
    int32_t *a = malloc(sizeof(int32_t) * (size_t)total);
    int32_t *b = malloc(sizeof(int32_t) * (size_t)total);
    uint8_t *mark = malloc((size_t)total);
    int count = [self startSet:a mark:mark];
    count = ULMStep([self.states bytes], total, a, count, cp, self.caseInsensitive, b, mark);
    free(a);
    free(b);
    free(mark);
    return count > 0;
}

- (BOOL)isUniversal {
    if (self.error != nil) return NO;
    if (self.universalState < 0) {
        ULMPattern *star = [ULMPattern patternWithString:@"*" variables:nil caseSensitive:!self.caseInsensitive];
        star.universalState = 1;
        self.universalState = (ULMIncludes(self, star) == 1) ? 1 : 0;
    }
    return self.universalState == 1;
}

@end

static int ULMCompareInt32(const void *a, const void *b) {
    int32_t x = *(const int32_t *)a, y = *(const int32_t *)b;
    return (x > y) - (x < y);
}

static void ULMCollectAlphabet(ULMPattern *p, NSMutableSet *set) {
    const ULMState *st = [p.states bytes];
    int total = [p stateCount];
    for (int i = 0; i < total; i++) {
        if (st[i].kind == ULMStChar) [set addObject:@(st[i].cp)];
    }
}

static int ULMIncludes(ULMPattern *big, ULMPattern *small) {
    if (big.error != nil || small.error != nil) return -1;
    if (big.caseInsensitive != small.caseInsensitive) return -1;
    BOOL ci = big.caseInsensitive;
    NSMutableSet *alphabetSet = [NSMutableSet set];
    ULMCollectAlphabet(big, alphabetSet);
    ULMCollectAlphabet(small, alphabetSet);
    for (uint32_t c = '0'; c <= 'z'; c++) {
        if ((c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')) [alphabetSet addObject:@(c)];
    }
    uint32_t other = 0xE000;
    while ([alphabetSet containsObject:@(other)]) other++;
    [alphabetSet addObject:@(other)];
    NSArray *alphabet = [alphabetSet allObjects];
    NSUInteger symbols = [alphabet count];
    uint32_t *sym = malloc(sizeof(uint32_t) * symbols);
    for (NSUInteger i = 0; i < symbols; i++) sym[i] = [[alphabet objectAtIndex:i] unsignedIntValue];

    const ULMState *bs = [big.states bytes];
    const ULMState *ss = [small.states bytes];
    int bn = [big stateCount], sn = [small stateCount];
    int32_t *bcur = malloc(sizeof(int32_t) * (size_t)bn), *bnext = malloc(sizeof(int32_t) * (size_t)bn);
    int32_t *scur = malloc(sizeof(int32_t) * (size_t)sn), *snext = malloc(sizeof(int32_t) * (size_t)sn);
    uint8_t *bmark = malloc((size_t)bn), *smark = malloc((size_t)sn);

    NSMutableSet *seen = [NSMutableSet set];
    NSMutableArray *queue = [NSMutableArray array];
    int result = 1;

    int bc = 0, sc = 0;
    memset(bmark, 0, (size_t)bn);
    memset(smark, 0, (size_t)sn);
    ULMAddState(bs, big.start, bcur, &bc, bmark);
    ULMAddState(ss, small.start, scur, &sc, smark);
    qsort(bcur, (size_t)bc, sizeof(int32_t), ULMCompareInt32);
    qsort(scur, (size_t)sc, sizeof(int32_t), ULMCompareInt32);
    NSMutableData *first = [NSMutableData data];
    int32_t header = sc;
    [first appendBytes:&header length:sizeof(header)];
    [first appendBytes:scur length:sizeof(int32_t) * (size_t)sc];
    [first appendBytes:bcur length:sizeof(int32_t) * (size_t)bc];
    [seen addObject:first];
    [queue addObject:first];

    NSUInteger head = 0;
    while (head < [queue count] && result == 1) {
        NSData *item = [queue objectAtIndex:head++];
        const int32_t *raw = [item bytes];
        int itemSmall = raw[0];
        int itemBig = (int)([item length] / sizeof(int32_t)) - 1 - itemSmall;
        const int32_t *smallSet = raw + 1;
        const int32_t *bigSet = raw + 1 + itemSmall;
        if (ULMAccepting(ss, smallSet, itemSmall) && !ULMAccepting(bs, bigSet, itemBig)) {
            result = 0;
            break;
        }
        for (NSUInteger k = 0; k < symbols; k++) {
            int ns = ULMStep(ss, sn, smallSet, itemSmall, sym[k], ci, snext, smark);
            if (ns == 0) continue;
            int nb = ULMStep(bs, bn, bigSet, itemBig, sym[k], ci, bnext, bmark);
            if (nb == 0) {
                result = 0;
                break;
            }
            qsort(snext, (size_t)ns, sizeof(int32_t), ULMCompareInt32);
            qsort(bnext, (size_t)nb, sizeof(int32_t), ULMCompareInt32);
            NSMutableData *key = [NSMutableData dataWithCapacity:sizeof(int32_t) * (size_t)(ns + nb + 1)];
            header = ns;
            [key appendBytes:&header length:sizeof(header)];
            [key appendBytes:snext length:sizeof(int32_t) * (size_t)ns];
            [key appendBytes:bnext length:sizeof(int32_t) * (size_t)nb];
            if (![seen containsObject:key]) {
                if ([seen count] >= kULMInclusionBudget) {
                    result = -1;
                    break;
                }
                [seen addObject:key];
                [queue addObject:key];
            }
        }
    }
    free(sym);
    free(bcur);
    free(bnext);
    free(scur);
    free(snext);
    free(bmark);
    free(smark);
    return result;
}

#pragma mark - Model

@interface ULMFinding : NSObject {
    int _severity;
    NSString *_code;
    NSString *_where;
    NSString *_message;
}
@property (nonatomic, assign) int severity;
@property (nonatomic, strong) NSString *code;
@property (nonatomic, strong) NSString *where;
@property (nonatomic, strong) NSString *message;
@end

@implementation ULMFinding
@synthesize severity = _severity;
@synthesize code = _code;
@synthesize where = _where;
@synthesize message = _message;
@end

@interface ULMComponent : NSObject {
    NSString *_where;
    NSString *_summary;
    ULMPattern *_path;
    ULMPattern *_fragment;
    ULMPattern *_queryWhole;
    NSDictionary *_queryItems;
    BOOL _exclude;
    BOOL _caseSensitive;
    BOOL _percentEncoded;
    BOOL _legacy;
    BOOL _broken;
}
@property (nonatomic, strong) NSString *where;
@property (nonatomic, strong) NSString *summary;
@property (nonatomic, strong) ULMPattern *path;
@property (nonatomic, strong) ULMPattern *fragment;
@property (nonatomic, strong) ULMPattern *queryWhole;
@property (nonatomic, strong) NSDictionary *queryItems;
@property (nonatomic, assign) BOOL exclude;
@property (nonatomic, assign) BOOL caseSensitive;
@property (nonatomic, assign) BOOL percentEncoded;
@property (nonatomic, assign) BOOL legacy;
@property (nonatomic, assign) BOOL broken;
@end

@implementation ULMComponent
@synthesize where = _where;
@synthesize summary = _summary;
@synthesize path = _path;
@synthesize fragment = _fragment;
@synthesize queryWhole = _queryWhole;
@synthesize queryItems = _queryItems;
@synthesize exclude = _exclude;
@synthesize caseSensitive = _caseSensitive;
@synthesize percentEncoded = _percentEncoded;
@synthesize legacy = _legacy;
@synthesize broken = _broken;
@end

@interface ULMApp : NSObject {
    NSString *_appID;
    NSMutableArray *_components;
    NSMutableArray *_entries;
}
@property (nonatomic, strong) NSString *appID;
@property (nonatomic, strong) NSMutableArray *components;
@property (nonatomic, strong) NSMutableArray *entries;
@end

@implementation ULMApp
@synthesize appID = _appID;
@synthesize components = _components;
@synthesize entries = _entries;
@end

@interface ULMURL : NSObject {
    NSString *_raw;
    NSString *_invalid;
    NSString *_scheme;
    NSString *_host;
    NSString *_port;
    NSString *_path;
    NSString *_query;
    NSString *_fragment;
    NSMutableArray *_notes;
}
@property (nonatomic, strong) NSString *raw;
@property (nonatomic, strong) NSString *invalid;
@property (nonatomic, strong) NSString *scheme;
@property (nonatomic, strong) NSString *host;
@property (nonatomic, strong) NSString *port;
@property (nonatomic, strong) NSString *path;
@property (nonatomic, strong) NSString *query;
@property (nonatomic, strong) NSString *fragment;
@property (nonatomic, strong) NSMutableArray *notes;
+ (ULMURL *)urlWithString:(NSString *)raw;
- (NSString *)queryValueForName:(NSString *)name decoded:(BOOL)decoded found:(BOOL *)found;
@end

@implementation ULMURL
@synthesize raw = _raw;
@synthesize invalid = _invalid;
@synthesize scheme = _scheme;
@synthesize host = _host;
@synthesize port = _port;
@synthesize path = _path;
@synthesize query = _query;
@synthesize fragment = _fragment;
@synthesize notes = _notes;

+ (ULMURL *)urlWithString:(NSString *)input {
    ULMURL *u = ULM_AR([[ULMURL alloc] init]);
    NSString *raw = [input stringByTrimmingCharactersInSet:[NSCharacterSet whitespaceAndNewlineCharacterSet]];
    u.raw = raw;
    u.notes = [NSMutableArray array];
    NSRange sep = [raw rangeOfString:@"://"];
    if (sep.location == NSNotFound || sep.location == 0) {
        u.invalid = @"not an absolute URL with a scheme";
        return u;
    }
    u.scheme = [[raw substringToIndex:sep.location] lowercaseString];
    NSString *rest = [raw substringFromIndex:NSMaxRange(sep)];
    NSUInteger len = [rest length];
    NSUInteger authEnd = len, queryAt = NSNotFound, fragmentAt = NSNotFound;
    for (NSUInteger i = 0; i < len; i++) {
        unichar c = [rest characterAtIndex:i];
        if (c == '#') {
            fragmentAt = i;
            if (authEnd == len) authEnd = i;
            break;
        }
        if (c == '?' && queryAt == NSNotFound) {
            queryAt = i;
            if (authEnd == len) authEnd = i;
        }
        if (c == '/' && authEnd == len && queryAt == NSNotFound) authEnd = i;
    }
    NSString *authority = [rest substringToIndex:authEnd];
    NSUInteger pathEnd = (queryAt != NSNotFound) ? queryAt : ((fragmentAt != NSNotFound) ? fragmentAt : len);
    NSString *path = [rest substringWithRange:NSMakeRange(authEnd, pathEnd - authEnd)];
    u.path = ([path length] == 0) ? @"/" : path;
    if (queryAt != NSNotFound) {
        NSUInteger queryEnd = (fragmentAt != NSNotFound) ? fragmentAt : len;
        u.query = [rest substringWithRange:NSMakeRange(queryAt + 1, queryEnd - queryAt - 1)];
    }
    if (fragmentAt != NSNotFound) u.fragment = [rest substringFromIndex:fragmentAt + 1];

    NSRange at = [authority rangeOfString:@"@" options:NSBackwardsSearch];
    if (at.location != NSNotFound) {
        [u.notes addObject:@"URL carries user info before the host, which Safari strips or warns about"];
        authority = [authority substringFromIndex:at.location + 1];
    }
    NSRange colon = [authority rangeOfString:@":" options:NSBackwardsSearch];
    NSRange bracket = [authority rangeOfString:@"]" options:NSBackwardsSearch];
    if (colon.location != NSNotFound && (bracket.location == NSNotFound || colon.location > bracket.location)) {
        u.port = [authority substringFromIndex:colon.location + 1];
        authority = [authority substringToIndex:colon.location];
    }
    u.host = [authority lowercaseString];
    if ([u.host length] == 0) {
        u.invalid = @"URL has no host";
        return u;
    }
    if (u.port != nil && [u.port length] > 0 && ![u.port isEqualToString:@"443"]) {
        [u.notes addObject:[NSString stringWithFormat:
            @"port %@ is not the default: the association file is only fetched from port 443 outside developer mode", u.port]];
    }
    BOOL unencoded = NO;
    for (NSUInteger i = 0; i < [raw length]; i++) {
        unichar c = [raw characterAtIndex:i];
        if (c <= 0x20 || c >= 0x7F) unencoded = YES;
    }
    if (unencoded) {
        [u.notes addObject:@"URL contains spaces or non ASCII characters: the system sees them percent encoded, so test the encoded form"];
    }
    BOOL clean = YES;
    ULMPercentDecode(u.path, &clean);
    if (!clean) [u.notes addObject:@"path has a malformed percent escape or decodes to invalid UTF-8"];
    return u;
}

- (NSString *)queryValueForName:(NSString *)name decoded:(BOOL)decoded found:(BOOL *)found {
    *found = NO;
    if (self.query == nil) return @"";
    NSString *value = @"";
    NSUInteger hits = 0;
    for (NSString *item in [self.query componentsSeparatedByString:@"&"]) {
        if ([item length] == 0) continue;
        NSRange eq = [item rangeOfString:@"="];
        NSString *n = (eq.location == NSNotFound) ? item : [item substringToIndex:eq.location];
        NSString *v = (eq.location == NSNotFound) ? @"" : [item substringFromIndex:eq.location + 1];
        if (decoded) {
            n = ULMPercentDecode(n, NULL);
            v = ULMPercentDecode(v, NULL);
        }
        if ([n isEqualToString:name]) {
            if (hits == 0) value = v;
            hits++;
        }
    }
    *found = hits > 0;
    if (hits > 1) {
        NSString *note = [NSString stringWithFormat:
            @"query item '%@' appears %lu times: the first value was used, the system's choice is not documented",
            name, (unsigned long)hits];
        if (![self.notes containsObject:note]) [self.notes addObject:note];
    }
    return value;
}

@end

@interface ULMSite : NSObject {
    NSMutableArray *_findings;
    NSMutableArray *_apps;
    NSMutableDictionary *_appsByID;
    NSDictionary *_variables;
    BOOL _legacyMode;
    BOOL _fatal;
    NSUInteger _entryCount;
}
@property (nonatomic, strong) NSMutableArray *findings;
@property (nonatomic, strong) NSMutableArray *apps;
@property (nonatomic, strong) NSMutableDictionary *appsByID;
@property (nonatomic, strong) NSDictionary *variables;
@property (nonatomic, assign) BOOL legacyMode;
@property (nonatomic, assign) BOOL fatal;
@property (nonatomic, assign) NSUInteger entryCount;
+ (ULMSite *)siteWithData:(NSData *)data legacyMode:(BOOL)legacy;
- (NSUInteger)countOfSeverity:(int)severity;
@end

#pragma mark - Component matching

typedef struct {
    BOOL path;
    BOOL query;
    BOOL fragment;
} ULMParts;

static ULMParts ULMMatchComponent(ULMComponent *c, ULMURL *u, NSString *pathOverride, NSString **why) {
    ULMParts parts = {NO, NO, NO};
    if (c.broken) {
        if (why) *why = @"component has an invalid pattern and never matches";
        return parts;
    }
    BOOL decode = !c.percentEncoded;
    NSString *path = (pathOverride != nil) ? pathOverride : u.path;
    if (decode) path = ULMPercentDecode(path, NULL);
    parts.path = (c.path == nil) || [c.path matches:path];
    if (!parts.path && why) {
        *why = [NSString stringWithFormat:@"path '%@' does not match '%@'", path, c.path.source];
    }

    NSString *fragment = (u.fragment != nil) ? u.fragment : @"";
    if (decode) fragment = ULMPercentDecode(fragment, NULL);
    parts.fragment = (c.fragment == nil) || [c.fragment matches:fragment];

    parts.query = YES;
    NSString *queryWhy = nil;
    if (c.queryWhole != nil) {
        NSString *query = (u.query != nil) ? u.query : @"";
        if (decode) query = ULMPercentDecode(query, NULL);
        if (![c.queryWhole matches:query]) {
            parts.query = NO;
            queryWhy = [NSString stringWithFormat:@"query '%@' does not match '%@'", query, c.queryWhole.source];
        }
    } else if (c.queryItems != nil) {
        for (NSString *name in [[c.queryItems allKeys] sortedArrayUsingSelector:@selector(compare:)]) {
            ULMPattern *p = [c.queryItems objectForKey:name];
            BOOL found = NO;
            NSString *value = [u queryValueForName:name decoded:decode found:&found];
            if (![p matches:value]) {
                parts.query = NO;
                queryWhy = found
                    ? [NSString stringWithFormat:@"query item '%@' has value '%@' which does not match '%@'", name, value, p.source]
                    : [NSString stringWithFormat:@"query item '%@' is missing and '%@' does not accept an empty value", name, p.source];
                break;
            }
        }
    }
    if (parts.path && why) {
        if (!parts.query) {
            *why = queryWhy;
        } else if (!parts.fragment) {
            *why = [NSString stringWithFormat:@"fragment '%@' does not match '%@'", fragment, c.fragment.source];
        }
    }
    return parts;
}

static BOOL ULMComponentMatches(ULMComponent *c, ULMURL *u) {
    ULMParts p = ULMMatchComponent(c, u, nil, NULL);
    return p.path && p.query && p.fragment;
}

static void ULMAppendWitness(NSMutableString *out, NSArray *tokens) {
    for (ULMToken *t in tokens) {
        switch (t.kind) {
            case ULMTokLiteral: [out appendString:ULMStringFromCodePoint(t.cp)]; break;
            case ULMTokAny: [out appendString:@"x"]; break;
            case ULMTokClass:
                [out appendString:(t.cls == ULMClassDigit || t.cls == ULMClassXDigit) ? @"0"
                                    : (t.cls == ULMClassUpper ? @"A" : @"a")];
                break;
            case ULMTokAlt:
                if ([t.alternatives count] > 0) ULMAppendWitness(out, [t.alternatives objectAtIndex:0]);
                break;
            default: break;
        }
    }
}

static BOOL ULMPartCovers(ULMPattern *a, ULMPattern *b, BOOL sameFlags) {
    if (a == nil) return YES;
    if ([a isUniversal]) return YES;
    if (b == nil || !sameFlags) return NO;
    if (b.witness == nil) {
        NSMutableString *w = [NSMutableString string];
        ULMAppendWitness(w, b.tokens);
        b.witness = w;
    }
    if (![a matches:b.witness]) return NO;
    return ULMIncludes(a, b) == 1;
}

static BOOL ULMCovers(ULMComponent *a, ULMComponent *b) {
    if (a.broken || b.broken) return NO;
    BOOL same = (a.caseSensitive == b.caseSensitive) && (a.percentEncoded == b.percentEncoded);
    if (!ULMPartCovers(a.path, b.path, same)) return NO;
    if (!ULMPartCovers(a.fragment, b.fragment, same)) return NO;
    if (a.queryWhole != nil && !ULMPartCovers(a.queryWhole, b.queryWhole, same)) return NO;
    for (NSString *name in a.queryItems) {
        ULMPattern *other = (b.queryWhole == nil) ? [b.queryItems objectForKey:name] : nil;
        if (!ULMPartCovers([a.queryItems objectForKey:name], other, same)) return NO;
    }
    return YES;
}

#pragma mark - Association file parsing

static BOOL ULMValidAppID(NSString *appID, NSString **problem) {
    NSRange dot = [appID rangeOfString:@"."];
    if (dot.location == NSNotFound) {
        *problem = @"has no dot: expected <10 character App ID prefix>.<bundle identifier>";
        return NO;
    }
    NSString *prefix = [appID substringToIndex:dot.location];
    NSString *bundle = [appID substringFromIndex:dot.location + 1];
    if ([prefix length] != 10) {
        *problem = [NSString stringWithFormat:
            @"starts with '%@', which is not a 10 character App ID prefix. A bare bundle identifier never matches", prefix];
        return NO;
    }
    for (NSUInteger i = 0; i < 10; i++) {
        unichar c = [prefix characterAtIndex:i];
        if (!((c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9'))) {
            *problem = @"has an App ID prefix with characters outside A-Z and 0-9. The prefix is case sensitive";
            return NO;
        }
    }
    if ([bundle length] == 0) {
        *problem = @"has an empty bundle identifier";
        return NO;
    }
    for (NSUInteger i = 0; i < [bundle length]; i++) {
        unichar c = [bundle characterAtIndex:i];
        if (c == '*') {
            *problem = @"uses a wildcard bundle identifier, which associated domains do not accept";
            return NO;
        }
        if (!((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '-')) {
            *problem = @"has a bundle identifier with characters outside letters, digits, dot and hyphen";
            return NO;
        }
    }
    return YES;
}

@implementation ULMSite
@synthesize findings = _findings;
@synthesize apps = _apps;
@synthesize appsByID = _appsByID;
@synthesize variables = _variables;
@synthesize legacyMode = _legacyMode;
@synthesize fatal = _fatal;
@synthesize entryCount = _entryCount;

- (void)add:(int)severity code:(NSString *)code where:(NSString *)where message:(NSString *)message {
    ULMFinding *f = ULM_AR([[ULMFinding alloc] init]);
    f.severity = severity;
    f.code = code;
    f.where = where;
    f.message = message;
    [self.findings addObject:f];
}

- (NSUInteger)countOfSeverity:(int)severity {
    NSUInteger n = 0;
    for (ULMFinding *f in self.findings) {
        if (f.severity == severity) n++;
    }
    return n;
}

- (ULMApp *)appForID:(NSString *)appID {
    ULMApp *app = [self.appsByID objectForKey:appID];
    if (app == nil) {
        app = ULM_AR([[ULMApp alloc] init]);
        app.appID = appID;
        app.components = [NSMutableArray array];
        app.entries = [NSMutableArray array];
        [self.appsByID setObject:app forKey:appID];
        [self.apps addObject:app];
    }
    return app;
}

- (BOOL)readFlag:(NSString *)key from:(NSDictionary *)dict where:(NSString *)where fallback:(BOOL)fallback {
    id v = [dict objectForKey:key];
    if (v == nil) return fallback;
    if (!ULMIsBool(v)) {
        [self add:ULMSeverityError code:@"ULM012" where:where message:[NSString stringWithFormat:
            @"'%@' must be a JSON boolean, found %@. The system ignores it and keeps %@",
            key, ULMCompactJSON(v), fallback ? @"true" : @"false"]];
        return fallback;
    }
    return [v boolValue];
}

- (void)lintPattern:(ULMPattern *)p part:(NSString *)part component:(ULMComponent *)c {
    if (p.error != nil) {
        c.broken = YES;
        [self add:ULMSeverityError code:@"ULM009" where:c.where message:[NSString stringWithFormat:
            @"%@ pattern '%@' is invalid: %@. This component never matches", part, p.source, p.error]];
        return;
    }
    BOOL isPath = [part isEqualToString:@"path"];
    NSArray *tokens = p.tokens;
    for (NSUInteger i = 0; i < [tokens count]; i++) {
        ULMToken *t = [tokens objectAtIndex:i];
        if (t.kind != ULMTokLiteral) continue;
        if (c.percentEncoded && (t.cp <= 0x20 || t.cp >= 0x7F)) {
            c.broken = YES;
            [self add:ULMSeverityError code:@"ULM010" where:c.where message:[NSString stringWithFormat:
                @"%@ pattern '%@' contains a raw space or non ASCII character while percentEncoded is true. "
                @"URLs carry it percent encoded, so this never matches. Encode the pattern or set percentEncoded to false",
                part, p.source]];
            return;
        }
        if (isPath && t.cp == '#') {
            c.broken = YES;
            [self add:ULMSeverityError code:@"ULM010" where:c.where message:[NSString stringWithFormat:
                @"path pattern '%@' contains '#', which can never appear in a URL path. Match fragments with the \"#\" key",
                p.source]];
            return;
        }
        if (!c.percentEncoded && t.cp == '%' && i + 2 < [tokens count]) {
            ULMToken *h1 = [tokens objectAtIndex:i + 1], *h2 = [tokens objectAtIndex:i + 2];
            if (h1.kind == ULMTokLiteral && h2.kind == ULMTokLiteral && h1.cp < 0x80 && h2.cp < 0x80 &&
                ULMHexValue((unichar)h1.cp) >= 0 && ULMHexValue((unichar)h2.cp) >= 0) {
                [self add:ULMSeverityWarning code:@"ULM025" where:c.where message:[NSString stringWithFormat:
                    @"%@ pattern '%@' looks percent encoded but percentEncoded is false, so it is compared with the decoded URL",
                    part, p.source]];
                break;
            }
        }
    }
    if (isPath) {
        if (![p canStartWith:'/']) {
            c.broken = YES;
            [self add:ULMSeverityError code:@"ULM010" where:c.where message:[NSString stringWithFormat:
                @"path pattern '%@' cannot match anything: every URL path starts with '/'", p.source]];
            return;
        }
        if ([p.source rangeOfString:@"://"].location != NSNotFound) {
            [self add:ULMSeverityWarning code:@"ULM025" where:c.where message:[NSString stringWithFormat:
                @"path pattern '%@' seems to include a scheme and host. Patterns only see the path", p.source]];
        }
        NSRange q = [p.source rangeOfString:@"?"];
        if (q.location != NSNotFound &&
            [[p.source substringFromIndex:q.location] rangeOfString:@"="].location != NSNotFound) {
            [self add:ULMSeverityWarning code:@"ULM025" where:c.where message:[NSString stringWithFormat:
                @"path pattern '%@' looks like it embeds a query string. '?' is a one character wildcard here%@",
                p.source, c.legacy ? @" and legacy paths cannot match queries at all" : @". Use the \"?\" key"]];
        }
    }
}

- (ULMComponent *)componentFromLegacyPath:(id)raw where:(NSString *)where {
    ULMComponent *c = ULM_AR([[ULMComponent alloc] init]);
    c.where = where;
    c.legacy = YES;
    c.caseSensitive = YES;
    c.percentEncoded = YES;
    c.summary = ULMCompactJSON(raw);
    if (![raw isKindOfClass:[NSString class]]) {
        c.broken = YES;
        [self add:ULMSeverityError code:@"ULM008" where:where message:@"legacy path entry must be a string"];
        return c;
    }
    NSString *pattern = raw;
    if ([pattern hasPrefix:@"NOT "]) {
        c.exclude = YES;
        pattern = [[pattern substringFromIndex:4]
            stringByTrimmingCharactersInSet:[NSCharacterSet whitespaceCharacterSet]];
    } else if ([[pattern lowercaseString] hasPrefix:@"not "] || [pattern hasPrefix:@"NOT/"] || [pattern hasPrefix:@"!"]) {
        [self add:ULMSeverityWarning code:@"ULM026" where:where message:[NSString stringWithFormat:
            @"'%@' looks like an exclusion, but only the exact prefix \"NOT \" in capitals followed by a space excludes", pattern]];
    }
    c.path = [ULMPattern patternWithString:pattern variables:nil caseSensitive:YES];
    [self lintPattern:c.path part:@"path" component:c];
    return c;
}

- (ULMComponent *)componentFromObject:(id)raw where:(NSString *)where caseSensitive:(BOOL)cs percentEncoded:(BOOL)pe {
    ULMComponent *c = ULM_AR([[ULMComponent alloc] init]);
    c.where = where;
    c.summary = ULMCompactJSON(raw);
    c.caseSensitive = cs;
    c.percentEncoded = pe;
    if (![raw isKindOfClass:[NSDictionary class]]) {
        c.broken = YES;
        [self add:ULMSeverityError code:@"ULM008" where:where message:[NSString stringWithFormat:
            @"component must be a JSON object, found %@. Legacy path strings belong under \"paths\"",
            ULMTruncate(c.summary, 40)]];
        return c;
    }
    NSDictionary *d = raw;
    NSArray *known = @[@"/", @"?", @"#", @"exclude", @"comment", @"caseSensitive", @"percentEncoded"];
    NSMutableArray *unknown = [NSMutableArray array];
    for (NSString *key in [[d allKeys] sortedArrayUsingSelector:@selector(compare:)]) {
        if (![known containsObject:key]) [unknown addObject:key];
    }
    BOOL hasMatcher = [d objectForKey:@"/"] != nil || [d objectForKey:@"?"] != nil || [d objectForKey:@"#"] != nil;
    if ([unknown count] > 0 && !hasMatcher) {
        [self add:ULMSeverityError code:@"ULM007" where:where message:[NSString stringWithFormat:
            @"unrecognised key%@ '%@' and no \"/\", \"?\" or \"#\" key. Unknown keys are ignored, so this component matches every URL",
            [unknown count] > 1 ? @"s" : @"", [unknown componentsJoinedByString:@"', '"]]];
    } else if ([unknown count] > 0) {
        [self add:ULMSeverityWarning code:@"ULM020" where:where message:[NSString stringWithFormat:
            @"unrecognised key%@ '%@' is ignored. Valid keys: / ? # exclude comment caseSensitive percentEncoded",
            [unknown count] > 1 ? @"s" : @"", [unknown componentsJoinedByString:@"', '"]]];
    } else if (!hasMatcher) {
        [self add:ULMSeverityWarning code:@"ULM027" where:where message:
            @"component has no \"/\", \"?\" or \"#\" key, so it matches every URL on the domain. Write {\"/\": \"*\"} if that is intended"];
    }
    c.exclude = [self readFlag:@"exclude" from:d where:where fallback:NO];
    c.caseSensitive = [self readFlag:@"caseSensitive" from:d where:where fallback:cs];
    c.percentEncoded = [self readFlag:@"percentEncoded" from:d where:where fallback:pe];

    id path = [d objectForKey:@"/"];
    if (path != nil) {
        if ([path isKindOfClass:[NSString class]]) {
            c.path = [ULMPattern patternWithString:path variables:self.variables caseSensitive:c.caseSensitive];
            [self lintPattern:c.path part:@"path" component:c];
        } else {
            c.broken = YES;
            [self add:ULMSeverityError code:@"ULM008" where:where message:@"\"/\" must be a string pattern"];
        }
    }
    id fragment = [d objectForKey:@"#"];
    if (fragment != nil) {
        if ([fragment isKindOfClass:[NSString class]]) {
            c.fragment = [ULMPattern patternWithString:fragment variables:self.variables caseSensitive:c.caseSensitive];
            [self lintPattern:c.fragment part:@"fragment" component:c];
        } else {
            c.broken = YES;
            [self add:ULMSeverityError code:@"ULM008" where:where message:@"\"#\" must be a string pattern"];
        }
    }
    id query = [d objectForKey:@"?"];
    if ([query isKindOfClass:[NSString class]]) {
        c.queryWhole = [ULMPattern patternWithString:query variables:self.variables caseSensitive:c.caseSensitive];
        [self lintPattern:c.queryWhole part:@"query" component:c];
    } else if ([query isKindOfClass:[NSDictionary class]]) {
        NSMutableDictionary *items = [NSMutableDictionary dictionary];
        for (NSString *name in [[(NSDictionary *)query allKeys] sortedArrayUsingSelector:@selector(compare:)]) {
            id value = [query objectForKey:name];
            if (![value isKindOfClass:[NSString class]]) {
                c.broken = YES;
                [self add:ULMSeverityError code:@"ULM008" where:where message:[NSString stringWithFormat:
                    @"query item '%@' must map to a string pattern, found %@", name, ULMCompactJSON(value)]];
                continue;
            }
            ULMPattern *p = [ULMPattern patternWithString:value variables:self.variables caseSensitive:c.caseSensitive];
            [self lintPattern:p part:[NSString stringWithFormat:@"query item '%@'", name] component:c];
            [items setObject:p forKey:name];
        }
        c.queryItems = items;
    } else if (query != nil) {
        c.broken = YES;
        [self add:ULMSeverityError code:@"ULM008" where:where message:
            @"\"?\" must be a string pattern or an object of query item names to string patterns"];
    }
    return c;
}

- (NSDictionary *)readVariables:(id)raw {
    NSMutableDictionary *out = [NSMutableDictionary dictionary];
    if (raw == nil) return out;
    NSString *where = @"applinks.substitutionVariables";
    if (![raw isKindOfClass:[NSDictionary class]]) {
        [self add:ULMSeverityError code:@"ULM008" where:where message:@"must be an object of names to arrays of strings"];
        return out;
    }
    for (NSString *name in [[(NSDictionary *)raw allKeys] sortedArrayUsingSelector:@selector(compare:)]) {
        id values = [raw objectForKey:name];
        NSString *at = [NSString stringWithFormat:@"%@.%@", where, name];
        if (ULMIsBuiltinName(name)) {
            [self add:ULMSeverityWarning code:@"ULM028" where:at message:[NSString stringWithFormat:
                @"$(%@) is a built in variable and cannot be redefined. The built in meaning wins", name]];
            continue;
        }
        if ([name length] == 0 || [name rangeOfCharacterFromSet:
                [NSCharacterSet characterSetWithCharactersInString:@"$()"]].location != NSNotFound) {
            [self add:ULMSeverityError code:@"ULM009" where:at message:@"variable names cannot be empty or contain $, ( or )"];
            continue;
        }
        if (![values isKindOfClass:[NSArray class]] || [(NSArray *)values count] == 0) {
            [self add:ULMSeverityError code:@"ULM009" where:at message:@"must be a non empty array of strings"];
            continue;
        }
        for (id v in (NSArray *)values) {
            if (![v isKindOfClass:[NSString class]]) {
                [self add:ULMSeverityError code:@"ULM009" where:at message:[NSString stringWithFormat:
                    @"value %@ is not a string and is skipped", ULMCompactJSON(v)]];
            } else if ([(NSString *)v rangeOfString:@"$("].location != NSNotFound) {
                [self add:ULMSeverityError code:@"ULM009" where:at message:[NSString stringWithFormat:
                    @"value '%@' references another variable. Variables cannot nest", v]];
            }
        }
        [out setObject:values forKey:name];
    }
    return out;
}

- (void)lintAppList:(id)section name:(NSString *)name {
    if (section == nil) return;
    if (![section isKindOfClass:[NSDictionary class]]) {
        [self add:ULMSeverityError code:@"ULM003" where:name message:@"must be a JSON object"];
        return;
    }
    id apps = [section objectForKey:@"apps"];
    NSString *where = [name stringByAppendingString:@".apps"];
    if (![apps isKindOfClass:[NSArray class]]) {
        [self add:ULMSeverityError code:@"ULM003" where:where message:@"must be an array of application identifiers"];
        return;
    }
    for (NSUInteger i = 0; i < [(NSArray *)apps count]; i++) {
        id appID = [apps objectAtIndex:i];
        NSString *problem = nil;
        if (![appID isKindOfClass:[NSString class]]) {
            problem = @"is not a string";
        } else {
            ULMValidAppID(appID, &problem);
        }
        if (problem != nil) {
            [self add:ULMSeverityError code:@"ULM005" where:[NSString stringWithFormat:@"%@[%lu]", where, (unsigned long)i]
                message:[NSString stringWithFormat:@"application identifier %@ %@", ULMCompactJSON(appID), problem]];
        }
    }
}

- (void)readEntry:(id)raw index:(NSUInteger)index defaults:(NSDictionary *)siteDefaults {
    NSString *where = [NSString stringWithFormat:@"applinks.details[%lu]", (unsigned long)index];
    if (![raw isKindOfClass:[NSDictionary class]]) {
        [self add:ULMSeverityError code:@"ULM003" where:where message:@"details entry must be a JSON object"];
        return;
    }
    NSDictionary *entry = raw;
    NSMutableArray *appIDs = [NSMutableArray array];
    id many = [entry objectForKey:@"appIDs"];
    id one = [entry objectForKey:@"appID"];
    if (many != nil && ![many isKindOfClass:[NSArray class]]) {
        [self add:ULMSeverityError code:@"ULM004" where:where message:@"\"appIDs\" must be an array of strings"];
        many = nil;
    }
    if (one != nil && ![one isKindOfClass:[NSString class]]) {
        [self add:ULMSeverityError code:@"ULM004" where:where message:@"\"appID\" must be a string"];
        one = nil;
    }
    if (self.legacyMode) {
        if (one != nil) [appIDs addObject:one];
        if (one == nil && many != nil) {
            [self add:ULMSeverityError code:@"ULM004" where:where message:
                @"entry only has \"appIDs\". iOS 12 and earlier read \"appID\", so this entry is invisible to them"];
        }
    } else if (many != nil) {
        for (id v in (NSArray *)many) {
            if ([v isKindOfClass:[NSString class]]) [appIDs addObject:v];
        }
        if (one != nil && ![appIDs containsObject:one]) {
            [self add:ULMSeverityWarning code:@"ULM030" where:where message:[NSString stringWithFormat:
                @"\"appID\" %@ is not listed in \"appIDs\". iOS 13 and later only read \"appIDs\", so that app gets no links there", one]];
        }
    } else if (one != nil) {
        [appIDs addObject:one];
    }
    if ([appIDs count] == 0) {
        if (!(self.legacyMode && many != nil)) {
            [self add:ULMSeverityError code:@"ULM004" where:where message:@"entry names no application: add \"appIDs\""];
        }
        return;
    }
    NSMutableArray *usable = [NSMutableArray array];
    for (NSString *appID in appIDs) {
        NSString *problem = nil;
        if (ULMValidAppID(appID, &problem)) {
            [usable addObject:appID];
        } else {
            [self add:ULMSeverityError code:@"ULM005" where:where message:[NSString stringWithFormat:
                @"application identifier '%@' %@. It is left out of the simulation", appID, problem]];
        }
    }
    appIDs = usable;

    NSDictionary *entryDefaults = [entry objectForKey:@"defaults"];
    if (entryDefaults != nil && ![entryDefaults isKindOfClass:[NSDictionary class]]) {
        [self add:ULMSeverityError code:@"ULM008" where:[where stringByAppendingString:@".defaults"] message:@"must be an object"];
        entryDefaults = nil;
    }
    NSString *defaultsWhere = [where stringByAppendingString:@".defaults"];
    BOOL cs = [self readFlag:@"caseSensitive" from:siteDefaults where:@"applinks.defaults" fallback:YES];
    BOOL pe = [self readFlag:@"percentEncoded" from:siteDefaults where:@"applinks.defaults" fallback:YES];
    cs = [self readFlag:@"caseSensitive" from:entryDefaults where:defaultsWhere fallback:cs];
    pe = [self readFlag:@"percentEncoded" from:entryDefaults where:defaultsWhere fallback:pe];

    NSMutableArray *components = [NSMutableArray array];
    id modern = [entry objectForKey:@"components"];
    id legacy = [entry objectForKey:@"paths"];
    BOOL useModern = !self.legacyMode && modern != nil;
    if (useModern) {
        if (![modern isKindOfClass:[NSArray class]]) {
            [self add:ULMSeverityError code:@"ULM006" where:where message:@"\"components\" must be an array"];
        } else {
            for (NSUInteger i = 0; i < [(NSArray *)modern count]; i++) {
                NSString *at = [NSString stringWithFormat:@"%@.components[%lu]", where, (unsigned long)i];
                [components addObject:[self componentFromObject:[modern objectAtIndex:i] where:at caseSensitive:cs percentEncoded:pe]];
            }
        }
        if (legacy != nil) {
            [self add:ULMSeverityNote code:@"ULM023" where:where message:
                @"entry has both \"components\" and \"paths\". iOS 13 and later ignore \"paths\". Run with --legacy to simulate older systems"];
        }
    } else if (legacy != nil) {
        if (![legacy isKindOfClass:[NSArray class]]) {
            [self add:ULMSeverityError code:@"ULM006" where:where message:@"\"paths\" must be an array of strings"];
        } else {
            for (NSUInteger i = 0; i < [(NSArray *)legacy count]; i++) {
                NSString *at = [NSString stringWithFormat:@"%@.paths[%lu]", where, (unsigned long)i];
                [components addObject:[self componentFromLegacyPath:[legacy objectAtIndex:i] where:at]];
            }
            if (!self.legacyMode) {
                [self add:ULMSeverityNote code:@"ULM023" where:where message:
                    @"entry uses legacy \"paths\" only. It still works, but it cannot match query strings or fragments and is always case sensitive"];
            }
        }
    } else if (self.legacyMode && modern != nil) {
        [self add:ULMSeverityError code:@"ULM006" where:where message:
            @"entry has \"components\" but no \"paths\". iOS 12 and earlier open nothing for these apps"];
    } else {
        [self add:ULMSeverityError code:@"ULM006" where:where message:
            @"entry has neither \"components\" nor \"paths\", so its apps never open a link"];
    }
    if ([components count] == 0 && (useModern ? [modern isKindOfClass:[NSArray class]] : [legacy isKindOfClass:[NSArray class]])) {
        [self add:ULMSeverityError code:@"ULM006" where:where message:@"pattern list is empty, so its apps never open a link"];
    }
    for (NSString *appID in appIDs) {
        ULMApp *app = [self appForID:appID];
        if ([app.entries count] > 0 && ![app.entries containsObject:@(index)]) {
            [self add:ULMSeverityWarning code:@"ULM022" where:where message:[NSString stringWithFormat:
                @"'%@' also appears in details[%@]. This tool evaluates its entries in file order as one list. "
                @"Apple does not document the order across entries, so merge them into one", appID, [app.entries objectAtIndex:0]]];
        }
        if (![app.entries containsObject:@(index)]) {
            [app.entries addObject:@(index)];
            [app.components addObjectsFromArray:components];
        }
    }
}

- (void)analyseShadowing {
    NSMutableSet *reported = [NSMutableSet set];
    for (ULMApp *app in self.apps) {
        NSArray *list = app.components;
        BOOL anyInclude = NO;
        for (ULMComponent *c in list) {
            if (!c.exclude && !c.broken) anyInclude = YES;
        }
        if (!anyInclude && [list count] > 0) {
            [self add:ULMSeverityError code:@"ULM014" where:[NSString stringWithFormat:@"app %@", app.appID] message:
                @"every usable component is an exclusion or invalid, so this app never opens a link"];
        }
        if ([list count] > kULMMaxShadowComponents) {
            [self add:ULMSeverityNote code:@"ULM029" where:[NSString stringWithFormat:@"app %@", app.appID] message:
                [NSString stringWithFormat:@"%lu components: reachability analysis skipped above %lu",
                    (unsigned long)[list count], (unsigned long)kULMMaxShadowComponents]];
            continue;
        }
        for (NSUInteger j = 1; j < [list count]; j++) {
            ULMComponent *later = [list objectAtIndex:j];
            if (later.broken || [reported containsObject:later.where]) continue;
            for (NSUInteger i = 0; i < j; i++) {
                ULMComponent *earlier = [list objectAtIndex:i];
                if (!ULMCovers(earlier, later)) continue;
                [reported addObject:later.where];
                NSString *by = [NSString stringWithFormat:@"%@ %@", earlier.where, ULMTruncate(earlier.summary, 60)];
                if (!earlier.exclude && later.exclude) {
                    [self add:ULMSeverityError code:@"ULM013" where:later.where message:[NSString stringWithFormat:
                        @"exclusion never fires. The first match wins and %@ already claims every URL this one would exclude. "
                        @"Move the exclusion above it", by]];
                } else if (earlier.exclude && !later.exclude) {
                    [self add:ULMSeverityWarning code:@"ULM021" where:later.where message:[NSString stringWithFormat:
                        @"unreachable. Every URL it matches is excluded first by %@", by]];
                } else {
                    [self add:ULMSeverityWarning code:@"ULM021" where:later.where message:[NSString stringWithFormat:
                        @"redundant. Every URL it matches is already matched by %@", by]];
                }
                break;
            }
        }
    }
}

+ (ULMSite *)siteWithData:(NSData *)data legacyMode:(BOOL)legacy {
    ULMSite *site = ULM_AR([[ULMSite alloc] init]);
    site.findings = [NSMutableArray array];
    site.apps = [NSMutableArray array];
    site.appsByID = [NSMutableDictionary dictionary];
    site.variables = @{};
    site.legacyMode = legacy;

    const uint8_t *bytes = [data bytes];
    NSUInteger length = [data length];
    if (length > kULMMaxFileBytes) {
        [site add:ULMSeverityError code:@"ULM011" where:@"file" message:[NSString stringWithFormat:
            @"file is %lu bytes. Apple's CDN rejects association files larger than %lu bytes uncompressed",
            (unsigned long)length, (unsigned long)kULMMaxFileBytes]];
    }
    if (length >= 1 && bytes[0] == 0x30) {
        site.fatal = YES;
        [site add:ULMSeverityError code:@"ULM001" where:@"file" message:
            @"file starts with a DER sequence. It looks CMS signed, the pre iOS 9 format. Serve plain unsigned JSON"];
        return site;
    }
    if (length >= 3 && bytes[0] == 0xEF && bytes[1] == 0xBB && bytes[2] == 0xBF) {
        [site add:ULMSeverityWarning code:@"ULM024" where:@"file" message:
            @"file starts with a UTF-8 byte order mark. Strict JSON parsers reject it, so remove it"];
        data = [data subdataWithRange:NSMakeRange(3, length - 3)];
    }
    NSError *error = nil;
    id root = [NSJSONSerialization JSONObjectWithData:data options:0 error:&error];
    if (root == nil || ![root isKindOfClass:[NSDictionary class]]) {
        site.fatal = YES;
        NSString *detail = (root == nil) ? [error localizedDescription] : @"top level value is not an object";
        [site add:ULMSeverityError code:@"ULM001" where:@"file" message:[NSString stringWithFormat:
            @"not valid JSON: %@. A 404 page or a redirect body saved as the association file is the usual cause", detail]];
        return site;
    }
    [site lintAppList:[root objectForKey:@"webcredentials"] name:@"webcredentials"];
    [site lintAppList:[root objectForKey:@"appclips"] name:@"appclips"];

    id applinks = [root objectForKey:@"applinks"];
    if (![applinks isKindOfClass:[NSDictionary class]]) {
        site.fatal = YES;
        [site add:ULMSeverityError code:@"ULM002" where:@"applinks" message:
            @"no \"applinks\" object, so no universal link can open an app from this domain"];
        return site;
    }
    id legacyApps = [applinks objectForKey:@"apps"];
    if (legacyApps != nil && !([legacyApps isKindOfClass:[NSArray class]] && [(NSArray *)legacyApps count] == 0)) {
        [site add:ULMSeverityWarning code:@"ULM024" where:@"applinks.apps" message:
            @"\"apps\" must be an empty array when present. iOS 12 and earlier reject the file otherwise"];
    } else if (legacyApps == nil && legacy) {
        [site add:ULMSeverityError code:@"ULM003" where:@"applinks.apps" message:
            @"iOS 12 and earlier require \"apps\": [] inside applinks"];
    }
    site.variables = [site readVariables:[applinks objectForKey:@"substitutionVariables"]];
    NSDictionary *defaults = [applinks objectForKey:@"defaults"];
    if (defaults != nil && ![defaults isKindOfClass:[NSDictionary class]]) {
        [site add:ULMSeverityError code:@"ULM008" where:@"applinks.defaults" message:@"must be an object"];
        defaults = nil;
    }
    for (NSString *key in [[applinks allKeys] sortedArrayUsingSelector:@selector(compare:)]) {
        if (![@[@"apps", @"details", @"defaults", @"substitutionVariables"] containsObject:key]) {
            [site add:ULMSeverityWarning code:@"ULM020" where:@"applinks" message:[NSString stringWithFormat:
                @"unrecognised key '%@' is ignored", key]];
        }
    }

    id details = [applinks objectForKey:@"details"];
    NSArray *entries = nil;
    if ([details isKindOfClass:[NSArray class]]) {
        entries = details;
    } else if ([details isKindOfClass:[NSDictionary class]]) {
        [site add:ULMSeverityWarning code:@"ULM024" where:@"applinks.details" message:
            @"details is an object keyed by app ID, a format from 2015. Entries are read in sorted key order here. Convert it to an array"];
        NSMutableArray *converted = [NSMutableArray array];
        for (NSString *key in [[details allKeys] sortedArrayUsingSelector:@selector(compare:)]) {
            id body = [details objectForKey:key];
            NSMutableDictionary *entry = [NSMutableDictionary dictionary];
            if ([body isKindOfClass:[NSDictionary class]]) [entry addEntriesFromDictionary:body];
            [entry setObject:key forKey:@"appID"];
            [converted addObject:entry];
        }
        entries = converted;
    }
    if (entries == nil || [entries count] == 0) {
        site.fatal = YES;
        [site add:ULMSeverityError code:@"ULM003" where:@"applinks.details" message:
            @"missing or empty, so no universal link can open an app from this domain"];
        return site;
    }
    site.entryCount = [entries count];
    for (NSUInteger i = 0; i < [entries count]; i++) {
        [site readEntry:[entries objectAtIndex:i] index:i defaults:defaults];
    }
    [site analyseShadowing];
    return site;
}

@end

#pragma mark - Evaluation

@interface ULMDecision : NSObject {
    ULMApp *_app;
    BOOL _opens;
    ULMComponent *_component;
    NSString *_reason;
    NSMutableArray *_hints;
    NSMutableArray *_trace;
}
@property (nonatomic, strong) ULMApp *app;
@property (nonatomic, assign) BOOL opens;
@property (nonatomic, strong) ULMComponent *component;
@property (nonatomic, strong) NSString *reason;
@property (nonatomic, strong) NSMutableArray *hints;
@property (nonatomic, strong) NSMutableArray *trace;
@end

@implementation ULMDecision
@synthesize app = _app;
@synthesize opens = _opens;
@synthesize component = _component;
@synthesize reason = _reason;
@synthesize hints = _hints;
@synthesize trace = _trace;
@end

static NSString *ULMToggleSlash(NSString *path) {
    if ([path isEqualToString:@"/"]) return nil;
    if ([path hasSuffix:@"/"]) return [path substringToIndex:[path length] - 1];
    return [path stringByAppendingString:@"/"];
}

static ULMPattern *ULMRelaxed(ULMPattern *p) {
    if (p == nil || p.error != nil) return p;
    return [ULMPattern patternWithString:p.source variables:p.variables caseSensitive:NO];
}

static void ULMCollectHints(ULMDecision *d, ULMURL *u) {
    NSArray *list = d.app.components;
    for (ULMComponent *c in list) {
        if (c.exclude || c.broken) continue;
        NSString *why = nil;
        ULMParts parts = ULMMatchComponent(c, u, nil, &why);
        if (parts.path && !(parts.query && parts.fragment) && (c.path != nil)) {
            [d.hints addObject:[NSString stringWithFormat:@"%@ matches the path, but %@", c.where, why]];
            break;
        }
    }
    NSString *toggled = ULMToggleSlash(u.path);
    for (ULMComponent *c in list) {
        if (c.exclude || c.broken || [d.hints count] >= 3) continue;
        if (toggled != nil) {
            ULMParts parts = ULMMatchComponent(c, u, toggled, NULL);
            if (parts.path && parts.query && parts.fragment) {
                [d.hints addObject:[NSString stringWithFormat:@"%@ would match if the path %@ a trailing slash",
                    c.where, [u.path hasSuffix:@"/"] ? @"did not have" : @"had"]];
                break;
            }
        }
    }
    for (ULMComponent *c in list) {
        if (c.exclude || c.broken || !c.caseSensitive || [d.hints count] >= 3) continue;
        ULMComponent *relaxed = ULM_AR([[ULMComponent alloc] init]);
        relaxed.caseSensitive = NO;
        relaxed.percentEncoded = c.percentEncoded;
        relaxed.path = ULMRelaxed(c.path);
        relaxed.fragment = ULMRelaxed(c.fragment);
        relaxed.queryWhole = ULMRelaxed(c.queryWhole);
        if (c.queryItems != nil) {
            NSMutableDictionary *items = [NSMutableDictionary dictionary];
            for (NSString *name in c.queryItems) [items setObject:ULMRelaxed([c.queryItems objectForKey:name]) forKey:name];
            relaxed.queryItems = items;
        }
        if (ULMComponentMatches(relaxed, u)) {
            [d.hints addObject:[NSString stringWithFormat:
                @"%@ differs only by letter case. Set \"caseSensitive\": false if case should not matter", c.where]];
            break;
        }
    }
    for (ULMComponent *c in list) {
        if (c.exclude || c.broken || c.legacy || [d.hints count] >= 3) continue;
        BOOL original = c.percentEncoded;
        c.percentEncoded = !original;
        BOOL hit = ULMComponentMatches(c, u);
        c.percentEncoded = original;
        if (hit) {
            [d.hints addObject:[NSString stringWithFormat:
                @"%@ would match with \"percentEncoded\": %@. The pattern and the URL disagree about encoding",
                c.where, original ? @"false" : @"true"]];
            break;
        }
    }
}

static ULMDecision *ULMDecide(ULMApp *app, ULMURL *u, BOOL explain) {
    ULMDecision *d = ULM_AR([[ULMDecision alloc] init]);
    d.app = app;
    d.hints = [NSMutableArray array];
    d.trace = [NSMutableArray array];
    for (ULMComponent *c in app.components) {
        NSString *why = nil;
        ULMParts parts = ULMMatchComponent(c, u, nil, &why);
        BOOL hit = parts.path && parts.query && parts.fragment;
        if (explain) {
            [d.trace addObject:[NSString stringWithFormat:@"%@ %@ %@%@", hit ? @"hit " : @"miss", c.where,
                ULMTruncate(c.summary, 60), (hit || why == nil) ? @"" : [@": " stringByAppendingString:why]]];
        }
        if (!hit) continue;
        d.component = c;
        d.opens = !c.exclude;
        d.reason = c.exclude ? @"excluded" : @"matched";
        return d;
    }
    d.reason = @"no component matched";
    ULMCollectHints(d, u);
    return d;
}

static NSString *ULMNormaliseDomain(NSString *value) {
    NSString *d = [[value stringByTrimmingCharactersInSet:[NSCharacterSet whitespaceCharacterSet]] lowercaseString];
    for (NSString *service in @[@"applinks:", @"webcredentials:", @"appclips:", @"activitycontinuation:"]) {
        if ([d hasPrefix:service]) d = [d substringFromIndex:[service length]];
    }
    NSRange mode = [d rangeOfString:@"?"];
    if (mode.location != NSNotFound) d = [d substringToIndex:mode.location];
    return d;
}

static BOOL ULMDomainMatches(NSString *domain, NSString *host) {
    if ([domain hasPrefix:@"*."]) {
        return [host hasSuffix:[domain substringFromIndex:1]] && [host length] > [domain length] - 1;
    }
    return [domain isEqualToString:host];
}

@interface ULMCase : NSObject {
    NSString *_urlString;
    NSString *_expect;
    NSString *_expectApp;
    NSString *_origin;
}
@property (nonatomic, strong) NSString *urlString;
@property (nonatomic, strong) NSString *expect;
@property (nonatomic, strong) NSString *expectApp;
@property (nonatomic, strong) NSString *origin;
@end

@implementation ULMCase
@synthesize urlString = _urlString;
@synthesize expect = _expect;
@synthesize expectApp = _expectApp;
@synthesize origin = _origin;
@end

static NSDictionary *ULMEvaluate(ULMSite *site, ULMCase *test, NSArray *domains, NSString *onlyApp, BOOL explain) {
    NSMutableDictionary *r = [NSMutableDictionary dictionary];
    ULMURL *u = [ULMURL urlWithString:test.urlString];
    [r setObject:u.raw forKey:@"url"];
    NSMutableArray *openers = [NSMutableArray array];
    NSMutableArray *perApp = [NSMutableArray array];
    NSMutableArray *hints = [NSMutableArray array];
    NSMutableArray *trace = [NSMutableArray array];
    NSString *reason = nil;
    NSString *rule = nil;

    if (u.invalid != nil) {
        reason = u.invalid;
    } else if (![u.scheme isEqualToString:@"https"]) {
        reason = [NSString stringWithFormat:@"scheme is %@. Only https links are universal links", u.scheme];
    } else {
        BOOL hostOK = [domains count] == 0;
        for (NSString *domain in domains) {
            if (ULMDomainMatches(domain, u.host)) hostOK = YES;
        }
        if (!hostOK) {
            reason = [NSString stringWithFormat:@"host %@ is not covered by the associated domains (%@)",
                u.host, [domains componentsJoinedByString:@", "]];
        }
    }
    if (reason == nil) {
        NSString *excludedBy = nil;
        for (ULMApp *app in site.apps) {
            if (onlyApp != nil && ![app.appID isEqualToString:onlyApp]) continue;
            ULMDecision *d = ULMDecide(app, u, explain);
            NSMutableDictionary *row = [NSMutableDictionary dictionary];
            [row setObject:app.appID forKey:@"app"];
            [row setObject:@(d.opens) forKey:@"opens"];
            [row setObject:d.reason forKey:@"reason"];
            if (d.component != nil) [row setObject:d.component.where forKey:@"rule"];
            [perApp addObject:row];
            for (NSString *line in d.trace) [trace addObject:[NSString stringWithFormat:@"%@: %@", app.appID, line]];
            if (d.opens) {
                [openers addObject:app.appID];
                if (rule == nil) rule = [NSString stringWithFormat:@"%@ %@", d.component.where, ULMTruncate(d.component.summary, kULMSummaryWidth)];
            } else if (d.component != nil && excludedBy == nil) {
                excludedBy = [NSString stringWithFormat:@"excluded by %@ %@", d.component.where,
                    ULMTruncate(d.component.summary, kULMSummaryWidth)];
            }
            for (NSString *hint in d.hints) {
                if (![hints containsObject:hint]) [hints addObject:hint];
            }
        }
        if ([openers count] == 0) reason = (excludedBy != nil) ? excludedBy : @"no component matched";
        if ([openers count] > 1) {
            [u.notes addObject:[NSString stringWithFormat:
                @"%lu apps claim this URL (%@). Which installed app opens is up to the system, so make the patterns disjoint",
                (unsigned long)[openers count], [openers componentsJoinedByString:@", "]]];
        }
    }
    BOOL opens = [openers count] > 0;
    [r setObject:opens ? @"open" : @"web" forKey:@"verdict"];
    [r setObject:openers forKey:@"apps"];
    [r setObject:perApp forKey:@"decisions"];
    [r setObject:u.notes forKey:@"notes"];
    [r setObject:opens ? @[] : hints forKey:@"hints"];
    if (explain) [r setObject:trace forKey:@"trace"];
    if (rule != nil) [r setObject:rule forKey:@"rule"];
    if (reason != nil) [r setObject:reason forKey:@"reason"];
    if (test.origin != nil) [r setObject:test.origin forKey:@"origin"];

    if (test.expect != nil) {
        BOOL pass;
        NSString *expected = test.expect;
        if (test.expectApp != nil) {
            BOOL appOpens = [openers containsObject:test.expectApp];
            pass = [test.expect isEqualToString:@"open"] ? appOpens : !appOpens;
            expected = [NSString stringWithFormat:@"%@ %@", test.expect, test.expectApp];
            if ([site.appsByID objectForKey:test.expectApp] == nil) {
                pass = NO;
                [r setObject:[NSString stringWithFormat:@"expected app %@ is not in the association file", test.expectApp]
                      forKey:@"expectationError"];
            }
        } else {
            pass = [test.expect isEqualToString:@"open"] == opens;
        }
        [r setObject:expected forKey:@"expected"];
        [r setObject:@(pass) forKey:@"pass"];
    }
    return r;
}

#pragma mark - Input and reports

static NSArray *ULMParseCases(NSString *text, NSString *origin, NSMutableArray *problems) {
    NSMutableArray *out = [NSMutableArray array];
    NSUInteger lineNumber = 0;
    for (NSString *rawLine in [text componentsSeparatedByString:@"\n"]) {
        lineNumber++;
        NSString *line = [rawLine stringByTrimmingCharactersInSet:[NSCharacterSet whitespaceAndNewlineCharacterSet]];
        if ([line length] == 0 || [line hasPrefix:@"#"]) continue;
        NSMutableArray *words = [NSMutableArray array];
        for (NSString *w in [line componentsSeparatedByCharactersInSet:[NSCharacterSet whitespaceCharacterSet]]) {
            if ([w length] > 0) [words addObject:w];
        }
        ULMCase *c = ULM_AR([[ULMCase alloc] init]);
        c.origin = [NSString stringWithFormat:@"%@:%lu", origin, (unsigned long)lineNumber];
        NSString *first = [[words objectAtIndex:0] lowercaseString];
        if ([first isEqualToString:@"open"] || [first isEqualToString:@"web"]) {
            if ([words count] < 2 || [words count] > 3) {
                [problems addObject:[NSString stringWithFormat:@"%@: expected '%@ <url> [appID]'", c.origin, first]];
                continue;
            }
            c.expect = first;
            c.urlString = [words objectAtIndex:1];
            if ([words count] == 3) c.expectApp = [words objectAtIndex:2];
        } else if ([words count] == 1) {
            c.urlString = [words objectAtIndex:0];
        } else {
            [problems addObject:[NSString stringWithFormat:
                @"%@: line must be '<url>', 'open <url> [appID]' or 'web <url> [appID]'", c.origin]];
            continue;
        }
        [out addObject:c];
    }
    return out;
}

static NSString *ULMSeverityName(int severity) {
    return severity == ULMSeverityError ? @"error" : (severity == ULMSeverityWarning ? @"warning" : @"note");
}

static void ULMPrintText(ULMSite *site, NSArray *results, NSString *file, NSUInteger bytes, BOOL lint, BOOL quiet) {
    if (!quiet) {
        ULMOut([NSString stringWithFormat:@"%@: %lu bytes, %lu details entr%@, %lu app%@, %@ rules",
            file, (unsigned long)bytes, (unsigned long)site.entryCount, site.entryCount == 1 ? @"y" : @"ies",
            (unsigned long)[site.apps count], [site.apps count] == 1 ? @"" : @"s",
            site.legacyMode ? @"legacy paths (iOS 12 and earlier)" : @"components (iOS 13 and later)"]);
    }
    if (lint) {
        for (int severity = ULMSeverityError; severity <= ULMSeverityNote; severity++) {
            if (quiet && severity != ULMSeverityError) continue;
            for (ULMFinding *f in site.findings) {
                if (f.severity != severity) continue;
                ULMOut([NSString stringWithFormat:@"  %-7s %@  %@", [ULMSeverityName(severity) UTF8String], f.code, f.where]);
                ULMOut([NSString stringWithFormat:@"          %@", f.message]);
            }
        }
    }
    for (NSDictionary *r in results) {
        NSNumber *pass = [r objectForKey:@"pass"];
        BOOL failed = (pass != nil) && ![pass boolValue];
        if (quiet && !failed) continue;
        BOOL opens = [[r objectForKey:@"verdict"] isEqualToString:@"open"];
        NSString *detail = opens
            ? [NSString stringWithFormat:@"-> %@ via %@", [[r objectForKey:@"apps"] componentsJoinedByString:@", "], [r objectForKey:@"rule"]]
            : [r objectForKey:@"reason"];
        NSString *tag = failed ? @"FAIL" : ((pass != nil) ? @"ok  " : @"    ");
        ULMOut([NSString stringWithFormat:@"%@ %@  %@", tag, opens ? @"OPEN" : @"WEB ", [r objectForKey:@"url"]]);
        ULMOut([NSString stringWithFormat:@"          %@", detail]);
        if (failed) {
            NSString *problem = [r objectForKey:@"expectationError"];
            ULMOut([NSString stringWithFormat:@"          expected: %@ (%@)%@", [r objectForKey:@"expected"],
                [r objectForKey:@"origin"], problem ? [@". " stringByAppendingString:problem] : @""]);
        }
        for (NSString *hint in [r objectForKey:@"hints"]) ULMOut([NSString stringWithFormat:@"          hint: %@", hint]);
        for (NSString *note in [r objectForKey:@"notes"]) ULMOut([NSString stringWithFormat:@"          note: %@", note]);
        for (NSString *line in [r objectForKey:@"trace"]) ULMOut([NSString stringWithFormat:@"          try:  %@", line]);
    }
}

static NSDictionary *ULMSummary(ULMSite *site, NSArray *results, BOOL lint) {
    NSUInteger open = 0, failed = 0, expected = 0;
    for (NSDictionary *r in results) {
        if ([[r objectForKey:@"verdict"] isEqualToString:@"open"]) open++;
        NSNumber *pass = [r objectForKey:@"pass"];
        if (pass != nil) {
            expected++;
            if (![pass boolValue]) failed++;
        }
    }
    return @{
        @"errors": @(lint ? [site countOfSeverity:ULMSeverityError] : 0),
        @"warnings": @(lint ? [site countOfSeverity:ULMSeverityWarning] : 0),
        @"notes": @(lint ? [site countOfSeverity:ULMSeverityNote] : 0),
        @"urls": @([results count]),
        @"open": @(open),
        @"web": @([results count] - open),
        @"expectations": @(expected),
        @"failedExpectations": @(failed)
    };
}

#pragma mark - Self test

static NSString *const kULMSelfTestFile =
    @"{\"applinks\":{\"substitutionVariables\":{\"food\":[\"burrito\",\"pizza\"]},"
    @"\"details\":[{\"appIDs\":[\"ABCDE12345.com.example.shop\"],\"components\":["
    @"{\"/\":\"/admin/*\",\"exclude\":true},"
    @"{\"/\":\"/$(lang)_$(region)/$(food)/*\"},"
    @"{\"/\":\"/item/*\",\"?\":{\"id\":\"????\"}},"
    @"{\"/\":\"/docs/*\",\"#\":\"sec-*\",\"caseSensitive\":false},"
    @"{\"/\":\"/café/*\",\"percentEncoded\":false},"
    @"{\"/\":\"/shop/*\"},"
    @"{\"/\":\"/shop/private/*\",\"exclude\":true},"
    @"{\"path\":\"/typo\"}]}]}}";

static int ULMSelfTest(void) {
    int failures = 0;
    NSDictionary *vars = @{@"food": @[@"burrito", @"pizza"], @"v": @[@"v?", @"beta*"]};
    NSArray *matchCases = @[
        @[@"/buy/*", @"/buy/", ULMYes(), ULMYes()], @[@"/buy/*", @"/buy", ULMYes(), ULMNo()],
        @[@"/help/?*", @"/help/", ULMYes(), ULMNo()], @[@"/help/?*", @"/help/a", ULMYes(), ULMYes()],
        @[@"*", @"", ULMYes(), ULMYes()], @[@"/a?c", @"/abc", ULMYes(), ULMYes()], @[@"/a?c", @"/ac", ULMYes(), ULMNo()],
        @[@"/**/x", @"/a/b/x", ULMYes(), ULMYes()], @[@"/price$", @"/price$", ULMYes(), ULMYes()],
        @[@"/$(lang)_$(region)/*", @"/en_US/x", ULMYes(), ULMYes()], @[@"/$(lang)_$(region)/*", @"/en_us/x", ULMYes(), ULMNo()],
        @[@"/$(lang)_$(region)/*", @"/en_us/x", ULMNo(), ULMYes()], @[@"/$(lang)/", @"/zz9/", ULMYes(), ULMNo()],
        @[@"/$(digit)$(digit)", @"/42", ULMYes(), ULMYes()], @[@"/$(digit)$(digit)", @"/4a", ULMYes(), ULMNo()],
        @[@"/$(xdigit)$(upper)", @"/fQ", ULMYes(), ULMYes()], @[@"/$(xdigit)$(upper)", @"/fq", ULMYes(), ULMNo()],
        @[@"/$(food)/x", @"/pizza/x", ULMYes(), ULMYes()], @[@"/$(food)/x", @"/taco/x", ULMYes(), ULMNo()],
        @[@"/$(v)/x", @"/v2/x", ULMYes(), ULMYes()], @[@"/$(v)/x", @"/beta-3/x", ULMYes(), ULMYes()], @[@"/$(v)/x", @"/v/x", ULMYes(), ULMNo()],
        @[@"/Shop", @"/shop", ULMYes(), ULMNo()], @[@"/Shop", @"/shop", ULMNo(), ULMYes()],
        @[@"/é", @"/É", ULMNo(), ULMYes()], @[@"/?", @"/\U0001F600", ULMYes(), ULMYes()]
    ];
    for (NSArray *t in matchCases) {
        ULMPattern *p = [ULMPattern patternWithString:[t objectAtIndex:0] variables:vars caseSensitive:[[t objectAtIndex:2] boolValue]];
        BOOL got = [p matches:[t objectAtIndex:1]];
        if (p.error != nil || got != [[t objectAtIndex:3] boolValue]) {
            failures++;
            ULMErr([NSString stringWithFormat:@"self test: pattern '%@' on '%@' gave %d %@", [t objectAtIndex:0],
                [t objectAtIndex:1], got, p.error ? p.error : @""]);
        }
    }
    NSArray *inclusionCases = @[
        @[@"*", @"/buy/*", @1], @[@"/buy/*", @"*", @0], @[@"/a*", @"/a?*", @1], @[@"/a?*", @"/a*", @0],
        @[@"/$(alpha)", @"/x", @1], @[@"/x", @"/$(alpha)", @0], @[@"/*/b", @"/a/b", @1],
        @[@"/$(alnum)*", @"/$(digit)$(lower)", @1], @[@"*a*", @"*ab*", @1], @[@"*ab*", @"*a*", @0],
        @[@"/$(food)/*", @"/pizza/slice", @1], @[@"/pizza/*", @"/$(food)/*", @0], @[@"/?*", @"/$(lang)", @1],
        @[@"*?*", @"*", @0], @[@"**", @"*", @1]
    ];
    for (NSArray *t in inclusionCases) {
        ULMPattern *big = [ULMPattern patternWithString:[t objectAtIndex:0] variables:vars caseSensitive:YES];
        ULMPattern *small = [ULMPattern patternWithString:[t objectAtIndex:1] variables:vars caseSensitive:YES];
        int got = ULMIncludes(big, small);
        if (got != [[t objectAtIndex:2] intValue]) {
            failures++;
            ULMErr([NSString stringWithFormat:@"self test: '%@' includes '%@' gave %d", [t objectAtIndex:0], [t objectAtIndex:1], got]);
        }
    }
    ULMSite *site = [ULMSite siteWithData:[kULMSelfTestFile dataUsingEncoding:NSUTF8StringEncoding] legacyMode:NO];
    NSArray *urlCases = @[
        @[@"https://example.com/admin/users", @"web"], @[@"https://example.com/fr_CA/pizza/1", @"open"],
        @[@"https://example.com/fr_CA/sushi/1", @"open"], @[@"https://example.com/item/9?id=1234", @"open"],
        @[@"https://example.com/docs/a#SEC-2", @"open"], @[@"https://example.com/caf%C3%A9/menu", @"open"],
        @[@"https://example.com/shop/private/1", @"open"], @[@"http://example.com/shop/1", @"web"]
    ];
    for (NSArray *t in urlCases) {
        ULMCase *c = ULM_AR([[ULMCase alloc] init]);
        c.urlString = [t objectAtIndex:0];
        NSDictionary *r = ULMEvaluate(site, c, @[], nil, NO);
        if (![[r objectForKey:@"verdict"] isEqualToString:[t objectAtIndex:1]]) {
            failures++;
            ULMErr([NSString stringWithFormat:@"self test: %@ gave %@", c.urlString, [r objectForKey:@"verdict"]]);
        }
    }
    NSMutableSet *codes = [NSMutableSet set];
    for (ULMFinding *f in site.findings) [codes addObject:f.code];
    for (NSString *code in @[@"ULM013", @"ULM007"]) {
        if (![codes containsObject:code]) {
            failures++;
            ULMErr([NSString stringWithFormat:@"self test: expected finding %@ was not raised", code]);
        }
    }
    if (ULMIsBool(@1) || !ULMIsBool(ULMNo())) {
        failures++;
        ULMErr(@"self test: boolean detection is wrong on this Foundation");
    }
    ULMOut(failures == 0 ? @"self test passed" : [NSString stringWithFormat:@"self test FAILED: %d problem(s)", failures]);
    return failures == 0 ? ULMExitClean : ULMExitFailed;
}

#pragma mark - Entry point

static void ULMUsage(void) {
    ULMOut(@"UniversalLinkMatchSimulator: lint an apple-app-site-association file and predict which URLs open the app");
    ULMOut(@"");
    ULMOut(@"usage: UniversalLinkMatchSimulator [options] <association-file> [url ...]");
    ULMOut(@"");
    ULMOut(@"  --urls FILE     read test lines from FILE, or - for stdin. Each line is one of:");
    ULMOut(@"                    <url>                    report only");
    ULMOut(@"                    open <url> [appID]       fail unless the URL opens an app (or that app)");
    ULMOut(@"                    web <url> [appID]        fail if the URL opens an app (or that app)");
    ULMOut(@"  --domain HOST   associated domain from the entitlement, such as example.com or *.example.com.");
    ULMOut(@"                  Repeatable. URLs on other hosts are reported as WEB");
    ULMOut(@"  --app APPID     evaluate one application identifier only");
    ULMOut(@"  --legacy        simulate iOS 12 and earlier, which read \"appID\" and \"paths\"");
    ULMOut(@"  --explain       list every component tried for every URL");
    ULMOut(@"  --no-lint       skip file findings and only evaluate URLs");
    ULMOut(@"  --strict        exit 1 on warnings as well as errors");
    ULMOut(@"  --json          print one JSON document with sorted keys");
    ULMOut(@"  --quiet         print errors and failed expectations only");
    ULMOut(@"  --self-test     run the built in checks and exit");
    ULMOut(@"  --version       print the version");
    ULMOut(@"");
    ULMOut(@"exit codes: 0 clean, 1 lint errors or failed expectations, 2 usage or input error");
}

int main(int argc, const char *argv[]) {
    @autoreleasepool {
        NSString *file = nil, *urlsFile = nil, *onlyApp = nil;
        NSMutableArray *domains = [NSMutableArray array];
        NSMutableArray *cases = [NSMutableArray array];
        BOOL legacy = NO, explain = NO, lint = YES, strict = NO, json = NO, quiet = NO;
        BOOL optionsDone = NO;
        for (int i = 1; i < argc; i++) {
            NSString *arg = [NSString stringWithUTF8String:argv[i]];
            if (arg == nil) {
                ULMErr(@"argument is not valid UTF-8");
                return ULMExitUsage;
            }
            BOOL takesValue = [@[@"--urls", @"--domain", @"--app"] containsObject:arg];
            if (!optionsDone && takesValue) {
                if (i + 1 >= argc) {
                    ULMErr([NSString stringWithFormat:@"%@ needs a value", arg]);
                    return ULMExitUsage;
                }
                NSString *value = [NSString stringWithUTF8String:argv[++i]];
                if ([arg isEqualToString:@"--urls"]) urlsFile = value;
                else if ([arg isEqualToString:@"--domain"]) [domains addObject:ULMNormaliseDomain(value)];
                else onlyApp = value;
            } else if (!optionsDone && [arg isEqualToString:@"--"]) {
                optionsDone = YES;
            } else if (!optionsDone && [arg isEqualToString:@"--legacy"]) {
                legacy = YES;
            } else if (!optionsDone && [arg isEqualToString:@"--explain"]) {
                explain = YES;
            } else if (!optionsDone && [arg isEqualToString:@"--no-lint"]) {
                lint = NO;
            } else if (!optionsDone && [arg isEqualToString:@"--strict"]) {
                strict = YES;
            } else if (!optionsDone && [arg isEqualToString:@"--json"]) {
                json = YES;
            } else if (!optionsDone && [arg isEqualToString:@"--quiet"]) {
                quiet = YES;
            } else if (!optionsDone && [arg isEqualToString:@"--self-test"]) {
                return ULMSelfTest();
            } else if (!optionsDone && [arg isEqualToString:@"--version"]) {
                ULMOut(kULMVersion);
                return ULMExitClean;
            } else if (!optionsDone && ([arg isEqualToString:@"--help"] || [arg isEqualToString:@"-h"])) {
                ULMUsage();
                return ULMExitClean;
            } else if (!optionsDone && [arg hasPrefix:@"--"]) {
                ULMErr([NSString stringWithFormat:@"unknown option %@", arg]);
                return ULMExitUsage;
            } else if (file == nil) {
                file = arg;
            } else {
                ULMCase *c = ULM_AR([[ULMCase alloc] init]);
                c.urlString = arg;
                [cases addObject:c];
            }
        }
        if (file == nil) {
            ULMUsage();
            return ULMExitUsage;
        }
        NSData *data = [NSData dataWithContentsOfFile:file];
        if (data == nil) {
            ULMErr([NSString stringWithFormat:@"cannot read %@", file]);
            return ULMExitUsage;
        }
        if (urlsFile != nil) {
            NSData *raw = [urlsFile isEqualToString:@"-"]
                ? [[NSFileHandle fileHandleWithStandardInput] readDataToEndOfFile]
                : [NSData dataWithContentsOfFile:urlsFile];
            NSString *text = raw ? ULM_AR([[NSString alloc] initWithData:raw encoding:NSUTF8StringEncoding]) : nil;
            if (text == nil) {
                ULMErr([NSString stringWithFormat:@"cannot read %@ as UTF-8 text", urlsFile]);
                return ULMExitUsage;
            }
            NSMutableArray *problems = [NSMutableArray array];
            [cases addObjectsFromArray:ULMParseCases([text stringByReplacingOccurrencesOfString:@"\r" withString:@""],
                [urlsFile isEqualToString:@"-"] ? @"stdin" : urlsFile, problems)];
            if ([problems count] > 0) {
                for (NSString *p in problems) ULMErr(p);
                return ULMExitUsage;
            }
        }

        ULMSite *site = [ULMSite siteWithData:data legacyMode:legacy];
        if (onlyApp != nil && !site.fatal && [site.appsByID objectForKey:onlyApp] == nil) {
            ULMErr([NSString stringWithFormat:@"--app %@ is not in the association file. Known apps: %@", onlyApp,
                [[site.appsByID allKeys] componentsJoinedByString:@", "]]);
            return ULMExitUsage;
        }
        NSMutableArray *results = [NSMutableArray array];
        if (!site.fatal) {
            for (ULMCase *c in cases) [results addObject:ULMEvaluate(site, c, domains, onlyApp, explain)];
        }
        NSDictionary *summary = ULMSummary(site, results, lint || site.fatal);
        NSUInteger errors = (lint || site.fatal) ? [site countOfSeverity:ULMSeverityError] : 0;
        NSUInteger warnings = lint ? [site countOfSeverity:ULMSeverityWarning] : 0;
        NSUInteger failed = [[summary objectForKey:@"failedExpectations"] unsignedIntegerValue];
        BOOL ok = errors == 0 && failed == 0 && !(strict && warnings > 0);

        if (json) {
            NSMutableArray *findings = [NSMutableArray array];
            if (lint || site.fatal) {
                for (ULMFinding *f in site.findings) {
                    [findings addObject:@{@"severity": ULMSeverityName(f.severity), @"code": f.code,
                                          @"where": f.where, @"message": f.message}];
                }
            }
            NSMutableArray *apps = [NSMutableArray array];
            for (ULMApp *app in site.apps) {
                [apps addObject:@{@"appID": app.appID, @"components": @([app.components count]), @"entries": app.entries}];
            }
            NSDictionary *doc = @{
                @"version": kULMVersion, @"file": file, @"bytes": @([data length]),
                @"mode": legacy ? @"legacy" : @"components", @"apps": apps, @"findings": findings,
                @"urls": results, @"summary": summary, @"ok": @(ok)
            };
            NSMutableString *out = [NSMutableString string];
            ULMJSONAppend(out, doc, 0, YES);
            ULMOut(out);
        } else {
            ULMPrintText(site, results, file, [data length], lint || site.fatal, quiet);
            if (!quiet || !ok) {
                ULMOut([NSString stringWithFormat:
                    @"%@: %@ error(s), %@ warning(s), %@ note(s). %@ URL(s): %@ open, %@ web, %@ of %@ expectation(s) failed",
                    ok ? @"PASS" : @"FAIL", [summary objectForKey:@"errors"], [summary objectForKey:@"warnings"],
                    [summary objectForKey:@"notes"], [summary objectForKey:@"urls"], [summary objectForKey:@"open"],
                    [summary objectForKey:@"web"], [summary objectForKey:@"failedExpectations"],
                    [summary objectForKey:@"expectations"]]);
            }
        }
        return ok ? ULMExitClean : ULMExitFailed;
    }
}
