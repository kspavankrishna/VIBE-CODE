#lang racket/base

;; IAM Access Widening Prover
;; Decides whether an AWS IAM policy change allows any request the old policy refused,
;; and prints a concrete request that proves it.

(require json
         net/uri-codec
         racket/cmdline
         racket/list
         racket/port
         racket/set
         racket/string)

(provide (struct-out stmt)
         (struct-out request)
         (struct-out finding)
         (struct-out report)
         (struct-out opts)
         DEFAULT-OPTS
         ALWAYS-PRESENT
         HIGH-RISK-ACTIONS
         read-strict-json
         parse-policy
         load-policy
         decide
         prove-diff
         prove-forbidden
         render-text
         report->jsexpr
         exit-code-for
         main)

;; ---------------------------------------------------------------------------
;; Errors

;; bad-policy: the input is not a policy this tool can read. Exit 2.
;; undecided: a budget ran out or a construct cannot be modelled. Exit 3, never a pass.
(struct exn:bad-policy exn:fail ())
(struct exn:undecided exn:fail ())

(define (bad fmt . args)
  (raise (exn:bad-policy (apply format fmt args) (current-continuation-marks))))
(define (undecided fmt . args)
  (raise (exn:undecided (apply format fmt args) (current-continuation-marks))))

;; ---------------------------------------------------------------------------
;; Options and tables

(struct opts
  (max-nodes        ; search nodes per proof obligation
   max-states       ; automaton states per emptiness check
   max-assignments  ; combinations of policy variable values tried
   actions          ; #f, or a list of real action names that bounds the action space
   present)         ; extra condition keys assumed to be in every request
  #:transparent)

(define DEFAULT-OPTS (opts 200000 200000 512 #f '()))

;; Keys treated as present in every request. Without this, "Deny when SecureTransport is
;; false" would look bypassable by a request that carries no SecureTransport at all.
(define ALWAYS-PRESENT '("aws:securetransport" "aws:currenttime"))

(define HIGH-RISK-ACTIONS
  '(("iam:PassRole" . "hand a more privileged role to a service")
    ("iam:CreatePolicyVersion" . "rewrite a managed policy")
    ("iam:SetDefaultPolicyVersion" . "roll a managed policy to another version")
    ("iam:AttachUserPolicy" . "attach any managed policy to a user")
    ("iam:AttachRolePolicy" . "attach any managed policy to a role")
    ("iam:AttachGroupPolicy" . "attach any managed policy to a group")
    ("iam:PutUserPolicy" . "write an inline user policy")
    ("iam:PutRolePolicy" . "write an inline role policy")
    ("iam:PutGroupPolicy" . "write an inline group policy")
    ("iam:AddUserToGroup" . "join a more privileged group")
    ("iam:CreateAccessKey" . "mint long lived credentials")
    ("iam:CreateLoginProfile" . "set a console password")
    ("iam:UpdateLoginProfile" . "reset a console password")
    ("iam:UpdateAssumeRolePolicy" . "rewrite who may assume a role")
    ("iam:DeleteRolePermissionsBoundary" . "remove a permissions boundary")
    ("iam:DeleteUserPermissionsBoundary" . "remove a permissions boundary")
    ("sts:AssumeRole" . "move into another role")
    ("lambda:UpdateFunctionCode" . "run code as the function role")
    ("lambda:AddPermission" . "expose a function to other principals")
    ("ec2:RunInstances" . "start compute, with a role when PassRole is held")
    ("ssm:SendCommand" . "run commands on managed instances")
    ("ssm:StartSession" . "open a shell on managed instances")
    ("ecs:ExecuteCommand" . "open a shell in running tasks")
    ("cloudformation:CreateStack" . "create resources through a stack role")
    ("codebuild:StartBuild" . "run code as the build role")
    ("glue:UpdateDevEndpoint" . "change keys on a dev endpoint")
    ("sagemaker:CreatePresignedNotebookInstanceUrl" . "open a notebook as its role")
    ("bedrock-agentcore:InvokeAgentRuntime" . "drive an agent and its tools")
    ("secretsmanager:GetSecretValue" . "read secrets")
    ("ssm:GetParameter" . "read parameters, often secrets")
    ("kms:Decrypt" . "decrypt data")
    ("kms:PutKeyPolicy" . "take over a key")
    ("kms:CreateGrant" . "delegate use of a key")
    ("kms:ScheduleKeyDeletion" . "destroy a key and its data")
    ("s3:PutBucketPolicy" . "expose a bucket")
    ("s3:DeleteBucketPolicy" . "drop bucket protections")
    ("s3:PutBucketPublicAccessBlock" . "turn off public access blocking")
    ("s3:DeleteObject" . "delete objects")
    ("cloudtrail:StopLogging" . "silence the audit trail")
    ("cloudtrail:DeleteTrail" . "remove the audit trail")
    ("guardduty:DeleteDetector" . "turn off detection")
    ("organizations:LeaveOrganization" . "escape every SCP")
    ("rds:ModifyDBInstance" . "reset a database password")
    ("dynamodb:DeleteTable" . "destroy a table")))

;; Tried first so that a witness reads like a request someone would really send.
(define FAMILIAR-ACTIONS
  '("s3:GetObject" "s3:PutObject" "s3:ListBucket" "s3:ListAllMyBuckets" "ec2:DescribeInstances"
    "lambda:InvokeFunction" "dynamodb:GetItem" "dynamodb:PutItem" "sqs:SendMessage"
    "sqs:ReceiveMessage" "sns:Publish" "logs:PutLogEvents" "logs:CreateLogGroup"
    "ecr:GetAuthorizationToken" "ecr:BatchGetImage" "iam:GetRole" "iam:ListUsers"
    "sts:AssumeRoleWithWebIdentity" "sts:TagSession" "sts:GetCallerIdentity"
    "bedrock:InvokeModel" "events:PutEvents" "states:StartExecution" "cloudwatch:PutMetricData"
    "execute-api:Invoke" "es:ESHttpGet" "kinesis:PutRecord" "ssm:GetParameters"
    "route53:ChangeResourceRecordSets" "rds:DescribeDBInstances"))

(define ACTION-CASE
  (for/hash ([a (in-list (append (map car HIGH-RISK-ACTIONS) FAMILIAR-ACTIONS))])
    (values (string-downcase a) a)))

;; ---------------------------------------------------------------------------
;; Strict JSON
;;
;; The stock reader keeps the last of two duplicate keys. In a Condition block that silently
;; drops a restriction, so duplicates are an error here. Numbers stay as their source text.

(define (read-strict-json text)
  (define n (string-length text))
  (define pos 0)
  (define (where)
    (define before (substring text 0 (min pos n)))
    (define lines (regexp-split #rx"\n" before))
    (format "line ~a column ~a" (length lines) (add1 (string-length (last lines)))))
  (define (fail msg) (bad "invalid JSON at ~a: ~a" (where) msg))
  (define (peek) (if (< pos n) (string-ref text pos) #\nul))
  (define (skip!)
    (when (and (< pos n) (memv (string-ref text pos) '(#\space #\tab #\newline #\return)))
      (set! pos (add1 pos))
      (skip!)))
  (define (expect! c)
    (unless (and (< pos n) (char=? (peek) c)) (fail (format "expected ~s" (string c))))
    (set! pos (add1 pos)))
  (define (word! w v)
    (define end (+ pos (string-length w)))
    (unless (and (<= end n) (string=? (substring text pos end) w)) (fail "unexpected token"))
    (set! pos end)
    v)
  (define (hex4!)
    (define end (+ pos 4))
    (define s (and (<= end n) (substring text pos end)))
    (unless (and s (regexp-match? #px"^[0-9a-fA-F]{4}$" s)) (fail "bad \\u escape"))
    (set! pos end)
    (string->number s 16))
  (define (string!)
    (expect! #\")
    (define out (open-output-string))
    (let loop ()
      (when (>= pos n) (fail "unterminated string"))
      (define c (peek))
      (set! pos (add1 pos))
      (cond
        [(char=? c #\") (void)]
        [(char<? c #\space) (fail "control character in string")]
        [(char=? c #\\)
         (define e (peek))
         (set! pos (add1 pos))
         (case e
           [(#\" #\\ #\/) (write-char e out)]
           [(#\b) (write-char #\backspace out)]
           [(#\f) (write-char #\page out)]
           [(#\n) (write-char #\newline out)]
           [(#\r) (write-char #\return out)]
           [(#\t) (write-char #\tab out)]
           [(#\u)
            (define hi (hex4!))
            (cond
              [(<= #xD800 hi #xDBFF)
               (expect! #\\)
               (expect! #\u)
               (define lo (hex4!))
               (unless (<= #xDC00 lo #xDFFF) (fail "bad surrogate pair"))
               (write-char (integer->char (+ #x10000 (* #x400 (- hi #xD800)) (- lo #xDC00))) out)]
              [(<= #xDC00 hi #xDFFF) (fail "bad surrogate pair")]
              [else (write-char (integer->char hi) out)])]
           [else (fail "bad escape")])
         (loop)]
        [else (write-char c out) (loop)]))
    (get-output-string out))
  (define (value! depth)
    (when (> depth 64) (fail "nested too deeply"))
    (skip!)
    (case (peek)
      [(#\{)
       (expect! #\{)
       (skip!)
       (cond
         [(char=? (peek) #\}) (expect! #\}) (hash)]
         [else
          (let loop ([h (hash)])
            (skip!)
            (define k (string!))
            (when (hash-has-key? h k) (fail (format "duplicate key ~s" k)))
            (skip!)
            (expect! #\:)
            (define h* (hash-set h k (value! (add1 depth))))
            (skip!)
            (cond [(char=? (peek) #\,) (expect! #\,) (loop h*)]
                  [else (expect! #\}) h*]))])]
      [(#\[)
       (expect! #\[)
       (skip!)
       (cond
         [(char=? (peek) #\]) (expect! #\]) '()]
         [else
          (let loop ([acc '()])
            (define acc* (cons (value! (add1 depth)) acc))
            (skip!)
            (cond [(char=? (peek) #\,) (expect! #\,) (loop acc*)]
                  [else (expect! #\]) (reverse acc*)]))])]
      [(#\") (string!)]
      [(#\t) (word! "true" #t)]
      [(#\f) (word! "false" #f)]
      [(#\n) (word! "null" 'null)]
      [else
       (define m (regexp-match #px"^-?(?:0|[1-9][0-9]*)(?:\\.[0-9]+)?(?:[eE][-+]?[0-9]+)?"
                               text pos))
       (unless m (fail "unexpected character"))
       (set! pos (+ pos (string-length (car m))))
       (string->symbol (car m))]))
  (define v (value! 0))
  (skip!)
  (unless (= pos n) (fail "text after the document"))
  v)

;; ---------------------------------------------------------------------------
;; Patterns
;;
;; A pattern is a list of tokens: a char, a list of chars (one of them), 'any, 'star, and
;; the 'nc- forms that do not cross a colon (used by the Arn condition operators).

(define (lit s) (string->list s))
(define ACCOUNT (for/list ([_ 12]) (string->list "0123456789")))
(define NONEMPTY '(any star))

(define VAR-RX #px"^\\$\\{([^}]*)\\}")

;; "aws:username, 'nobody'" -> (values "aws:username" "nobody")
(define (split-variable body)
  (define m (regexp-match #px"^\\s*([^,]*?)\\s*(?:,\\s*'([^']*)'\\s*)?$" body))
  (unless m (bad "cannot read policy variable ${~a}" body))
  (define key (cadr m))
  (unless (regexp-match? #px"^[A-Za-z0-9-]+:[^:].*$" key)
    (bad "${~a} is not an IAM policy variable. Render Terraform or CloudFormation templates first"
         body))
  (values key (caddr m)))

;; Policy variables named in a string.
(define (variables-in s)
  (let loop ([i 0] [acc '()])
    (define m (and (< i (string-length s)) (regexp-match-positions #px"\\$\\{([^}]*)\\}" s i)))
    (cond
      [(not m) acc]
      [else
       (define body (substring s (caadr m) (cdadr m)))
       (loop (cdar m)
             (if (member body '("*" "?" "$"))
                 acc
                 (let-values ([(k d) (split-variable body)]) (cons (string-downcase k) acc))))])))

;; mode: 'glob, 'literal, 'nocase or 'arn. lookup: lower case key -> string or #f.
;; Returns #f when a variable has no value and no default: such a pattern matches nothing.
(define (template->tokens s mode expand? lookup)
  (define n (string-length s))
  (define colons-total (for/sum ([c (in-string s)]) (if (char=? c #\:) 1 0)))
  (define arn? (and (eq? mode 'arn) (>= colons-total 5)))
  (define wild? (memq mode '(glob arn)))
  (define (ch c)
    (if (and (eq? mode 'nocase) (not (char=? (char-upcase c) (char-downcase c))))
        (list (char-downcase c) (char-upcase c))
        c))
  (let loop ([i 0] [colons 0] [acc '()])
    (cond
      [(= i n) (collapse-stars (reverse acc))]
      [else
       (define c (string-ref s i))
       (define m (and expand? (char=? c #\$) (regexp-match VAR-RX (substring s i))))
       (define nc? (and arn? (< colons 5)))
       (cond
         [m
          (define body (cadr m))
          (define next (+ i (string-length (car m))))
          (cond
            [(member body '("*" "?" "$")) (loop next colons (cons (string-ref body 0) acc))]
            [else
             (define-values (key default) (split-variable body))
             (define v (or (lookup (string-downcase key)) default))
             (and v (loop next colons (append (reverse (map ch (string->list v))) acc)))])]
         [(and wild? (char=? c #\*)) (loop (add1 i) colons (cons (if nc? 'nc-star 'star) acc))]
         [(and wild? (char=? c #\?)) (loop (add1 i) colons (cons (if nc? 'nc-any 'any) acc))]
         [else (loop (add1 i) (if (char=? c #\:) (add1 colons) colons) (cons (ch c) acc))])])))

(define (collapse-stars toks)
  (cond [(or (null? toks) (null? (cdr toks))) toks]
        [(and (eq? (car toks) 'star) (eq? (cadr toks) 'star)) (collapse-stars (cdr toks))]
        [else (cons (car toks) (collapse-stars (cdr toks)))]))

(define (token-accepts? t c)
  (cond [(char? t) (char=? t c)]
        [(pair? t) (and (memv c t) #t)]
        [(memq t '(any star)) #t]
        [else (not (char=? c #\:))]))

(define (star? t) (or (eq? t 'star) (eq? t 'nc-star)))

;; Plain matcher used only by the replay evaluator. It shares nothing with the solver, so a
;; bug in one of them shows up as a disagreement instead of a wrong answer.
(define (tokens-match? toks str)
  (define n (string-length str))
  (define row
    (for/fold ([row (cons #t (for/list ([_ n]) #f))]) ([t (in-list toks)])
      (cond
        [(star? t)
         (let loop ([prev #f] [r row] [i -1] [acc '()])
           (if (null? r)
               (reverse acc)
               (let ([v (or (car r)
                            (and prev (>= i 0) (token-accepts? t (string-ref str i))))])
                 (loop v (cdr r) (add1 i) (cons v acc)))))]
        [else
         (cons #f (for/list ([ok (in-list row)] [c (in-string str)])
                    (and ok (token-accepts? t c))))])))
  (last row))

;; ---------------------------------------------------------------------------
;; Values: numbers, dates, addresses

(define (parse-number s)
  (or (and (regexp-match? #px"^[-+]?[0-9]+(\\.[0-9]+)?$" s)
           (parameterize ([read-decimal-as-inexact #f])
             (string->number s 10 'number-or-false 'decimal-as-exact)))
      (bad "~s is not a number" s)))

(define (days-from-civil y m d)
  (define y* (if (<= m 2) (sub1 y) y))
  (define era (floor (/ y* 400)))
  (define yoe (- y* (* era 400)))
  (define doy (+ (quotient (+ (* 153 (+ m (if (> m 2) -3 9))) 2) 5) (sub1 d)))
  (define doe (+ (* yoe 365) (quotient yoe 4) (- (quotient yoe 100)) doy))
  (+ (* era 146097) doe -719468))

(define (civil-from-days z0)
  (define z (+ z0 719468))
  (define era (floor (/ z 146097)))
  (define doe (- z (* era 146097)))
  (define yoe (quotient (- doe (quotient doe 1460) (- (quotient doe 36524)) (quotient doe 146096))
                        365))
  (define doy (- doe (- (+ (* 365 yoe) (quotient yoe 4)) (quotient yoe 100))))
  (define mp (quotient (+ (* 5 doy) 2) 153))
  (define m (if (< mp 10) (+ mp 3) (- mp 9)))
  (values (+ yoe (* era 400) (if (<= m 2) 1 0)) m
          (add1 (- doy (quotient (+ (* 153 mp) 2) 5)))))

(define DATE-RX
  #px"^(\\d{4})-(\\d{2})(?:-(\\d{2})(?:T(\\d{2}):(\\d{2})(?::(\\d{2})(\\.\\d+)?)?(Z|[-+]\\d{2}:?\\d{2})?)?)?$")

;; ISO 8601 or epoch seconds, as exact epoch seconds.
(define (parse-date s)
  (define m (regexp-match DATE-RX s))
  (cond
    [(regexp-match? #px"^-?[0-9]+(\\.[0-9]+)?$" s) (parse-number s)]
    [(not m) (bad "~s is not an ISO 8601 date" s)]
    [else
     (define (num i [d 0]) (let ([v (list-ref m i)]) (if v (string->number v) d)))
     (define mo (num 2))
     (define d (num 3 1))
     (unless (and (<= 1 mo 12) (<= 1 d 31) (<= (num 4) 23) (<= (num 5) 59) (<= (num 6) 60))
       (bad "~s is out of range for a date" s))
     (define days (days-from-civil (num 1) mo d))
     (let-values ([(y* m* d*) (civil-from-days days)])
       (unless (and (= m* mo) (= d* d)) (bad "~s is not a real calendar day" s)))
     (define zone (list-ref m 8))
     (define offset
       (cond [(or (not zone) (string=? zone "Z")) 0]
             [else
              (define z (string-replace (substring zone 1) ":" ""))
              (* (if (char=? (string-ref zone 0) #\-) -1 1)
                 (+ (* 3600 (string->number (substring z 0 2)))
                    (* 60 (string->number (substring z 2 4)))))]))
     (define frac (if (list-ref m 7) (parse-number (string-append "0" (list-ref m 7))) 0))
     (+ (* 86400 days) (* 3600 (num 4)) (* 60 (num 5)) (num 6) frac (- offset))]))

(define (pad n w) (let ([s (number->string n)])
                    (string-append (make-string (max 0 (- w (string-length s))) #\0) s)))

(define (number->text v)
  (if (integer? v) (number->string v) (number->string (exact->inexact v))))

(define (epoch->text v)
  (cond
    [(not (and (integer? v) (<= 0 v 253402300799))) (number->text v)]
    [else
     (define-values (y m d) (civil-from-days (quotient v 86400)))
     (define s (remainder v 86400))
     (format "~a-~a-~aT~a:~a:~aZ" (pad y 4) (pad m 2) (pad d 2) (pad (quotient s 3600) 2)
             (pad (quotient (remainder s 3600) 60) 2) (pad (remainder s 60) 2))]))

;; IPv4 lives at [0, 2^32) and IPv6 at V6-BASE + [0, 2^128) on one number line.
(define V6-BASE (expt 2 40))

(define (parse-ipv4 s)
  (define parts (string-split s "." #:trim? #f))
  (and (= (length parts) 4)
       (andmap (lambda (p) (regexp-match? #px"^(0|[1-9][0-9]{0,2})$" p)) parts)
       (let ([ns (map string->number parts)])
         (and (andmap (lambda (n) (<= n 255)) ns)
              (foldl (lambda (n acc) (+ (* acc 256) n)) 0 ns)))))

(define (parse-ipv6 s)
  (define (groups t)
    (cond
      [(string=? t "") '()]
      [else
       (define parts (string-split t ":" #:trim? #f))
       (define tail (last parts))
       (define v4 (and (regexp-match? #rx"[.]" tail) (parse-ipv4 tail)))
       (define heads (if v4 (drop-right parts 1) parts))
       (and (andmap (lambda (p) (regexp-match? #px"^[0-9a-fA-F]{1,4}$" p)) heads)
            (append (map (lambda (p) (string->number p 16)) heads)
                    (if v4 (list (quotient v4 65536) (remainder v4 65536)) '())))]))
  (define halves (string-split s "::" #:trim? #f))
  (define gs
    (case (length halves)
      [(1) (groups s)]
      [(2)
       (define a (groups (car halves)))
       (define b (groups (cadr halves)))
       (and a b (<= (+ (length a) (length b)) 7)
            (append a (for/list ([_ (- 8 (length a) (length b))]) 0) b))]
      [else #f]))
  (and gs (= (length gs) 8) (foldl (lambda (g acc) (+ (* acc 65536) g)) 0 gs)))

;; CIDR or bare address -> (lo . hi)
(define (parse-cidr s)
  (define m (regexp-match #px"^([^/]+)(?:/([0-9]{1,3}))?$" s))
  (define addr (and m (cadr m)))
  (define v4 (and addr (parse-ipv4 addr)))
  (define v6 (and addr (not v4) (parse-ipv6 addr)))
  (unless (or v4 v6) (bad "~s is not an IP address or CIDR" s))
  (define width (if v4 32 128))
  (define bits (if (caddr m) (string->number (caddr m)) width))
  (unless (<= bits width) (bad "~s has a prefix longer than the address" s))
  (define size (expt 2 (- width bits)))
  (define lo (+ (if v4 0 V6-BASE) (* size (quotient (or v4 v6) size))))
  (cons lo (+ lo size -1)))

(define (ip->text v)
  (cond
    [(< v V6-BASE)
     (string-join (for/list ([shift '(24 16 8 0)])
                    (number->string (bitwise-and (arithmetic-shift v (- shift)) 255))) ".")]
    [else
     (define x (- v V6-BASE))
     (define gs (for/list ([i (in-range 7 -1 -1)])
                  (bitwise-and (arithmetic-shift x (* -16 i)) 65535)))
     (string-join (map (lambda (g) (number->string g 16)) gs) ":")]))

;; ---------------------------------------------------------------------------
;; Policy model

;; parts: list of part. conds: list of cnd.
(struct stmt (doc index sid effect parts conds expand?) #:transparent)
;; key: 'action, 'resource or 'principal. positive?: #f for the Not form.
;; values: strings, or token lists for principals.
(struct part (key positive? values raw) #:transparent)
;; set: #f, 'all or 'any. family: string, number, ip or null.
(struct cnd (set family op negated? if-exists? key shown values) #:transparent)

(define (stmt-label s)
  (format "~a statement[~a]~a" (stmt-doc s) (stmt-index s)
          (if (stmt-sid s) (format " ~s" (stmt-sid s)) "")))

(define OPERATORS
  ;; lower case name -> (family op negated?)
  (hash "stringequals" '(string literal #f)
        "stringnotequals" '(string literal #t)
        "stringequalsignorecase" '(string nocase #f)
        "stringnotequalsignorecase" '(string nocase #t)
        "stringlike" '(string glob #f)
        "stringnotlike" '(string glob #t)
        "arnequals" '(string arn #f)
        "arnlike" '(string arn #f)
        "arnnotequals" '(string arn #t)
        "arnnotlike" '(string arn #t)
        "binaryequals" '(string literal #f)
        "bool" '(string bool #f)
        "numericequals" '(number = #f)
        "numericnotequals" '(number = #t)
        "numericlessthan" '(number < #f)
        "numericlessthanequals" '(number <= #f)
        "numericgreaterthan" '(number > #f)
        "numericgreaterthanequals" '(number >= #f)
        "dateequals" '(number d= #f)
        "datenotequals" '(number d= #t)
        "datelessthan" '(number d< #f)
        "datelessthanequals" '(number d<= #f)
        "dategreaterthan" '(number d> #f)
        "dategreaterthanequals" '(number d>= #f)
        "ipaddress" '(ip in #f)
        "notipaddress" '(ip in #t)
        "null" '(null null #f)))

(define (canonical-key k)
  (define d (string-downcase k))
  ;; The same instant under two names. Treating them as one key keeps them consistent.
  (if (string=? d "aws:epochtime") "aws:currenttime" d))

(define (as-strings v what)
  (define xs (if (list? v) v (list v)))
  (when (null? xs) (bad "~a is an empty list" what))
  (for/list ([x (in-list xs)])
    (cond [(string? x) x]
          [(eq? x #t) "true"]
          [(eq? x #f) "false"]
          [(and (symbol? x) (not (eq? x 'null))) (symbol->string x)]
          [else (bad "~a must hold strings" what)])))

(define (parse-condition key-label op-name key vals expand?)
  (define low (string-downcase op-name))
  (define-values (set rest)
    (cond [(string-prefix? low "forallvalues:") (values 'all (substring low 13))]
          [(string-prefix? low "foranyvalue:") (values 'any (substring low 12))]
          [else (values #f low)]))
  (define if-exists? (string-suffix? rest "ifexists"))
  (define base (if if-exists? (substring rest 0 (- (string-length rest) 8)) rest))
  (define spec (hash-ref OPERATORS base (lambda () (bad "~a: unknown condition operator ~s"
                                                        key-label op-name))))
  (define family (car spec))
  (when (and (eq? family 'null) (or set if-exists?))
    (bad "~a: ~s is not valid, Null takes no prefix or suffix" key-label op-name))
  (define bool? (eq? (cadr spec) 'bool))
  (define values*
    (for/list ([v (in-list vals)])
      (define s (if (or bool? (eq? family 'null)) (string-downcase v) v))
      (when (and (or bool? (eq? family 'null)) (not (member s '("true" "false"))))
        (bad "~a: ~a on ~a takes true or false, not ~s" key-label op-name key v))
      (when (and expand? (eq? family 'string)) (variables-in s))
      s))
  (define c (cnd set family (cadr spec) (caddr spec) if-exists? (canonical-key key) key values*))
  (unless (memq family '(string null)) (map (lambda (v) (value-pattern c v)) values*))
  c)

;; Non string pattern: (op . number) or (lo . hi).
(define (value-pattern c v)
  (case (cnd-family c)
    [(ip) (parse-cidr v)]
    [else
     (case (cnd-op c)
       [(d=) (cons '= (parse-date v))]
       [(d<) (cons '< (parse-date v))]
       [(d<=) (cons '<= (parse-date v))]
       [(d>) (cons '> (parse-date v))]
       [(d>=) (cons '>= (parse-date v))]
       [else (cons (cnd-op c) (parse-number v))])]))

;; One Principal entry as patterns over "Type:value". Account principals stand for the whole
;; account and a role stands for its sessions, but only in Principal. NotPrincipal is literal.
(define (principal-patterns type v widen?)
  (define acct
    (cond [(regexp-match #px"^([0-9]{12})$" v) => (lambda (m) (list 'nc-star (cadr m)))]
          [(regexp-match #px"^arn:([^:]+):iam::([0-9]{12}):root$" v) => cdr]
          [else #f]))
  (define role (regexp-match #px"^arn:([^:]+):iam::([0-9]{12}):role/(?:.*/)?([^/]+)$" v))
  (define (part-toks p) (if (symbol? p) (list #\a #\w #\s p) (lit p)))
  (define (arn p mid) (append (lit "AWS:arn:") (part-toks p) (lit mid)))
  (cond
    [(string=? v "*")
     (list (if (string=? type "AWS") '(star) (append (lit type) '(#\: any star))))]
    [(not (string=? type "AWS")) (list (lit (string-append type ":" v)))]
    [(and acct widen?)
     (list (append (arn (car acct) (format ":iam::~a:" (cadr acct))) '(star))
           (append (arn (car acct) (format ":sts::~a:" (cadr acct))) '(star)))]
    [acct (list (arn (car acct) (format ":iam::~a:root" (cadr acct))))]
    [(regexp-match? #rx"[*?]" v)
     (bad "Principal ~s: wildcards inside a principal are not allowed, use Condition" v)]
    [(and role widen?)
     (list (lit (string-append "AWS:" v))
           (append (lit (format "AWS:arn:~a:sts::~a:assumed-role/~a/"
                                (cadr role) (caddr role) (cadddr role)))
                   NONEMPTY))]
    [else (list (lit (string-append "AWS:" v)))]))

(define (parse-principal v widen? where)
  (cond
    [(equal? v "*") (values '((star)) '("*"))]
    [(hash? v)
     (define entries
       (for*/list ([(type vals) (in-hash v)]
                   [x (in-list (as-strings vals (format "~a Principal ~a" where type)))])
         (unless (member type '("AWS" "Service" "Federated" "CanonicalUser"))
           (bad "~a: unknown principal type ~s" where type))
         (cons type x)))
     (when (null? entries) (bad "~a: Principal is empty" where))
     (values (append-map (lambda (e) (principal-patterns (car e) (cdr e) widen?)) entries)
             (map (lambda (e) (string-append (car e) ":" (cdr e))) entries))]
    [else (bad "~a: Principal must be \"*\" or an object" where)]))

(define STATEMENT-KEYS
  '("Sid" "Effect" "Action" "NotAction" "Resource" "NotResource" "Principal" "NotPrincipal"
    "Condition"))

(define (parse-statement doc i s expand?)
  (define where (format "~a statement[~a]" doc i))
  (unless (hash? s) (bad "~a is not an object" where))
  (for ([k (in-hash-keys s)])
    (unless (member k STATEMENT-KEYS) (bad "~a: unknown element ~s" where k)))
  (define (get k) (hash-ref s k #f))
  (define effect (case (get "Effect")
                   [("Allow") 'allow]
                   [("Deny") 'deny]
                   [else (bad "~a: Effect must be Allow or Deny" where)]))
  (define (one-of pos neg required?)
    (define has-pos (hash-has-key? s pos))
    (define has-neg (hash-has-key? s neg))
    (when (and has-pos has-neg) (bad "~a has both ~a and ~a" where pos neg))
    (when (and required? (not has-pos) (not has-neg)) (bad "~a has no ~a or ~a" where pos neg))
    (cond [has-pos pos] [has-neg neg] [else #f]))
  (define p-el (one-of "Principal" "NotPrincipal" #f))
  (define a-el (one-of "Action" "NotAction" #t))
  (define r-el (one-of "Resource" "NotResource" (not p-el)))
  (define actions
    (for/list ([a (in-list (as-strings (get a-el) (format "~a ~a" where a-el)))])
      (unless (or (string=? a "*") (regexp-match? #px"^[A-Za-z0-9*?-]+:[A-Za-z0-9*?_-]+$" a))
        (bad "~a: ~s is not an action pattern" where a))
      (string-downcase a)))
  (define resources
    (and r-el (as-strings (get r-el) (format "~a ~a" where r-el))))
  (when (and resources expand?) (for-each variables-in resources))
  (define principal
    (if p-el
        (let-values ([(pats raw) (parse-principal (get p-el) (string=? p-el "Principal") where)])
          (list (part 'principal (string=? p-el "Principal") pats raw)))
        '()))
  (define conds
    (let ([c (hash-ref s "Condition" (hash))])
      (unless (hash? c) (bad "~a: Condition is not an object" where))
      (for*/list ([op (in-list (sort (hash-keys c) string<?))]
                  [block (in-value (hash-ref c op))]
                  [_ (in-value (unless (hash? block)
                                 (bad "~a: Condition ~a is not an object" where op)))]
                  [key (in-list (sort (hash-keys block) string<?))])
        (parse-condition where op key
                         (as-strings (hash-ref block key) (format "~a ~a ~a" where op key))
                         expand?))))
  (define sid (get "Sid"))
  (stmt doc i (and (string? sid) (not (string=? sid "")) sid) effect
        (append principal
                (list (part 'action (string=? a-el "Action") actions actions))
                (if r-el
                    (list (part 'resource (string=? r-el "Resource") resources resources))
                    '()))
        conds expand?))

;; Accepts a bare policy or the envelopes printed by the AWS CLI.
(define (unwrap j)
  (cond
    [(string? j)
     (define s (string-trim j))
     (unwrap (read-strict-json (if (string-prefix? s "%7B") (uri-decode s) s)))]
    [(not (hash? j)) (bad "the document is not a JSON object")]
    [(hash-has-key? j "Statement") j]
    [else
     (define k (findf (lambda (k) (hash-has-key? j k))
                      '("PolicyVersion" "PolicyDocument" "AssumeRolePolicyDocument" "Document"
                        "Policy" "Role")))
     (if k (unwrap (hash-ref j k)) (bad "no Statement element"))]))

;; -> list of stmt
(define (parse-policy text [name "policy"])
  (define j (with-handlers ([exn:bad-policy?
                             (lambda (e) (bad "~a: ~a" name (exn-message e)))])
              (unwrap (read-strict-json text))))
  (for ([k (in-hash-keys j)])
    (unless (member k '("Version" "Id" "Statement")) (bad "~a: unknown element ~s" name k)))
  (define version (hash-ref j "Version" "2008-10-17"))
  (unless (member version '("2012-10-17" "2008-10-17")) (bad "~a: unknown Version ~s" name version))
  ;; Under the 2008 language, which is also the default, ${aws:username} is plain text.
  (define expand? (equal? version "2012-10-17"))
  (define raw (hash-ref j "Statement"))
  (unless (or (hash? raw) (list? raw)) (bad "~a: Statement must be an object or a list" name))
  (define ss (for/list ([s (in-list (if (hash? raw) (list raw) raw))] [i (in-naturals)])
               (parse-statement name i s expand?)))
  (define with-principal (count has-principal? ss))
  (unless (memv with-principal (list 0 (length ss)))
    (bad "~a: some statements have a Principal and some do not" name))
  ss)

(define (has-principal? s) (and (findf (lambda (p) (eq? (part-key p) 'principal)) (stmt-parts s)) #t))

;; "none" stands for a policy that does not exist yet.
(define (load-policy path)
  (cond
    [(string=? path "none") '()]
    [else
     (define text
       (with-handlers ([exn:fail:filesystem? (lambda (e) (bad "cannot read ~a" path))])
         (if (string=? path "-")
             (port->string (current-input-port))
             (call-with-input-file path port->string))))
     (parse-policy text (if (string=? path "-") "stdin" path))]))

;; ---------------------------------------------------------------------------
;; Replay evaluator
;;
;; Decides one concrete request the way IAM documents it. The solver never calls this while
;; searching. Every witness is run through it afterwards.

;; principal, action, resource: strings or #f. context: key -> list of strings.
(struct request (principal action resource context) #:transparent)

(define (decide statements req)
  (define ctx (request-context req))
  (define (lookup k) (let ([v (hash-ref ctx k '())]) (and (pair? v) (car v))))
  (define (part-matches? p s)
    (define v (case (part-key p)
                [(action) (string-downcase (request-action req))]
                [(resource) (request-resource req)]
                [else (request-principal req)]))
    (define hit?
      (for/or ([pat (in-list (part-values p))])
        (define toks (if (string? pat)
                         (template->tokens pat 'glob (and (eq? (part-key p) 'resource)
                                                          (stmt-expand? s)) lookup)
                         pat))
        (and toks v (tokens-match? toks v))))
    (if (part-positive? p) hit? (not hit?)))
  (define (value-hits? c v s)
    (for/or ([pat (in-list (cnd-values c))])
      (case (cnd-family c)
        [(string)
         (define mode (if (eq? (cnd-op c) 'bool) 'nocase (cnd-op c)))
         (define toks (template->tokens pat mode (stmt-expand? s) lookup))
         (and toks (tokens-match? toks v))]
        [(ip)
         (define range (parse-cidr pat))
         (<= (car range) (car (parse-cidr v)) (cdr range))]
        [else
         (define p (value-pattern c pat))
         (compare (car p) (parse-date v) (cdr p))])))
  (define (cond-holds? c s)
    (define vs (hash-ref ctx (cnd-key c) '()))
    (define (ok? v) (let ([h (value-hits? c v s)]) (if (cnd-negated? c) (not h) h)))
    (cond
      [(eq? (cnd-family c) 'null)
       (and (member (if (null? vs) "true" "false") (cnd-values c)) #t)]
      [(null? vs)
       (case (cnd-set c)
         [(all) #t]
         [(any) (cnd-if-exists? c)]
         [else (or (cnd-if-exists? c) (cnd-negated? c))])]
      [(eq? (cnd-set c) 'any) (ormap ok? vs)]
      [else (andmap ok? vs)]))
  (define (hits? s)
    (and (andmap (lambda (p) (part-matches? p s)) (stmt-parts s))
         (andmap (lambda (c) (cond-holds? c s)) (stmt-conds s))))
  (define matched (filter hits? statements))
  (cond [(ormap (lambda (s) (eq? (stmt-effect s) 'deny)) matched) 'explicit-deny]
        [(pair? matched) 'allow]
        [else 'implicit-deny]))

(define (compare op a b)
  (case op [(=) (= a b)] [(<) (< a b)] [(<=) (<= a b)] [(>) (> a b)] [else (>= a b)]))

;; ---------------------------------------------------------------------------
;; Constraints
;;
;; Every element of a policy is an atom: a constraint on the values of one key. A key holds a
;; set of values. Absent is the empty set. The four quantifiers are closed under negation:
;;   any      some value is in the language
;;   all      every value is, so absent passes
;;   opt-any  absent, or some value is
;;   ne-all   present, and every value is
;; The language is the union of pats, complemented when pos? is #f.

(struct con (quant pos? kind pats) #:transparent)
(struct atom (key con) #:transparent)

(define (negate a)
  (define c (atom-con a))
  (atom (atom-key a)
        (con (case (con-quant c) [(any) 'all] [(all) 'any] [(opt-any) 'ne-all] [else 'opt-any])
             (not (con-pos? c)) (con-kind c) (con-pats c))))

(define (everything quant kind) (con quant #f kind '()))
(define (nothing quant kind) (con quant #t kind '()))
(define (exactly v) (con 'any #t 'string (list (lit v))))
(define (within pats) (con 'any #t 'string pats))

(define (statement-atoms s kinds lookup)
  (define (strings vals mode expand?)
    (filter values (map (lambda (v) (if (string? v) (template->tokens v mode expand? lookup) v))
                        vals)))
  (append
   (for/list ([p (in-list (stmt-parts s))])
     (atom (part-key p)
           (con 'any (part-positive? p) 'string
                (strings (part-values p) 'glob
                         (and (eq? (part-key p) 'resource) (stmt-expand? s))))))
   (for/list ([c (in-list (stmt-conds s))])
     (define kind (hash-ref kinds (cnd-key c)))
     (atom
      (cnd-key c)
      (case (cnd-family c)
        [(null)
         (define vs (remove-duplicates (cnd-values c)))
         (cond [(= (length vs) 2) (everything 'all kind)]
               [(equal? vs '("true")) (nothing 'all kind)]
               [else (everything 'any kind)])]
        [else
         (con (case (cnd-set c)
                [(all) 'all]
                [(any) (if (cnd-if-exists? c) 'opt-any 'any)]
                [else (if (or (cnd-negated? c) (cnd-if-exists? c)) 'all 'any)])
              (not (cnd-negated? c))
              kind
              (if (eq? kind 'string)
                  (strings (cnd-values c)
                           (if (eq? (cnd-op c) 'bool) 'nocase (cnd-op c))
                           (stmt-expand? s))
                  (map (lambda (v) (value-pattern c v)) (cnd-values c))))])))))

;; ---------------------------------------------------------------------------
;; Emptiness of one key

(define OTHER-CHARS
  (string->list "example0123456789bcdfghijknoqrstuvwyzABCDEFGHIJKLMNOPQRSTUVWXYZ-_.=@/+"))

;; Shortest string in every positive union and in no negative one, or #f.
;; Runs the patterns side by side as one position automaton. Only characters that some live
;; position names can behave differently, so one spare character stands for all the others.
(define (find-string constraints max-states)
  (define groups (list->vector constraints))
  (define ngroups (vector-length groups))
  (define-values (toks owner starts)
    (for*/fold ([toks '()] [owner '()] [starts '()] #:result
                (values (list->vector (reverse toks)) (list->vector (reverse owner)) starts))
               ([g ngroups] [pat (in-list (con-pats (vector-ref groups g)))])
      (define base (length toks))
      (define full (append pat '(end)))
      (values (append (reverse full) toks)
              (append (map (lambda (_) g) full) owner)
              (cons base starts))))
  (define (tok p) (vector-ref toks p))
  (define (positive? g) (con-pos? (vector-ref groups g)))
  (define (add p acc) (if (star? (tok p)) (add (add1 p) (cons p acc)) (cons p acc)))
  (define (universal? p) (and (eq? (tok p) 'star) (eq? (tok (add1 p)) 'end)))
  ;; Canonical state, or #f when no extension can succeed.
  (define (normalise ps)
    (define won (make-hasheqv))
    (define live (make-hasheqv))
    (define dead?
      (for/or ([p (in-list ps)])
        (define g (vector-ref owner p))
        (hash-set! live g #t)
        (and (universal? p)
             (cond [(positive? g) (hash-set! won g p) #f]
                   [else #t]))))
    (and (not dead?)
         (for/and ([g ngroups]) (or (not (positive? g)) (hash-ref live g #f)))
         (sort (remove-duplicates
                (append (hash-values won)
                        (filter (lambda (p) (not (hash-ref won (vector-ref owner p) #f))) ps))
                eqv?)
               <)))
  (define (accepting? st)
    (define ended (for/fold ([s (hasheqv)]) ([p (in-list st)])
                    (if (or (eq? (tok p) 'end) (universal? p))
                        (hash-set s (vector-ref owner p) #t)
                        s)))
    (for/and ([g ngroups]) (eq? (positive? g) (hash-ref ended g #f))))
  (define (candidates st)
    (define named
      (remove-duplicates
       (append-map (lambda (p)
                     (define t (tok p))
                     (cond [(char? t) (list t)]
                           [(pair? t) t]
                           [(memq t '(nc-star nc-any)) '(#\:)]
                           [else '()]))
                   st)
       eqv?))
    (define spare
      (or (findf (lambda (c) (not (memv c named))) OTHER-CHARS)
          (for/first ([i (in-naturals #x100)] #:unless (memv (integer->char i) named))
            (integer->char i))))
    (append named (list spare)))
  (define (step st c)
    (for/fold ([acc '()]) ([p (in-list st)])
      (define t (tok p))
      (cond [(eq? t 'end) acc]
            [(not (token-accepts? t c)) acc]
            [(star? t) (add p acc)]
            [else (add (add1 p) acc)])))
  (define start (normalise (append-map (lambda (p) (add p '())) starts)))
  (define seen (make-hash))
  (cond
    [(not start) #f]
    [(accepting? start) ""]
    [else
     (hash-set! seen start #t)
     (let level ([frontier (list (cons start '()))])
       (define found #f)
       (define next
         (for*/fold ([acc '()])
                    ([f (in-list frontier)] #:break found
                     [c (in-list (candidates (car f)))] #:break found)
           (define st (normalise (step (car f) c)))
           (cond
             [(or (not st) (hash-ref seen st #f)) acc]
             [else
              (hash-set! seen st #t)
              (when (> (hash-count seen) max-states)
                (undecided "a wildcard comparison needed more than ~a states" max-states))
              (define path (cons c (cdr f)))
              (when (accepting? st) (set! found (list->string (reverse path))))
              (cons (cons st path) acc)])))
       (cond [found found]
             [(null? next) #f]
             [else (level (reverse next))]))]))

;; Numbers and addresses change truth value only at the bounds that patterns mention, so a
;; finite set of test points is a complete check.
(define (find-point kind constraints)
  (define pats (append-map con-pats constraints))
  (define points
    (case kind
      [(ip)
       (filter (lambda (v) (or (<= 0 v (sub1 (expt 2 32)))
                               (<= V6-BASE v (+ V6-BASE (sub1 (expt 2 128))))))
               (append (list (car (parse-cidr "203.0.113.10")) (car (parse-cidr "2001:db8::1")))
                       (append-map (lambda (r) (list (car r) (cdr r) (add1 (cdr r)) (sub1 (car r))))
                                   pats)))]
      [else
       (define bounds (sort (remove-duplicates (map cdr pats)) <))
       (append (append-map (lambda (b) (list b (add1 b) (sub1 b))) bounds)
               (for/list ([a (in-list bounds)] [b (in-list (if (pair? bounds) (cdr bounds) '()))])
                 (/ (+ a b) 2))
               '(1))]))
  (define (hit? pat v)
    (if (eq? kind 'ip) (<= (car pat) v (cdr pat)) (compare (car pat) v (cdr pat))))
  (for/first ([v (in-list points)]
              #:when (for/and ([c (in-list constraints)])
                       (eq? (con-pos? c) (ormap (lambda (p) (hit? p v)) (con-pats c)))))
    v))

;; ---------------------------------------------------------------------------
;; Solver

(struct env (kinds multi memo options [nodes #:mutable]) #:transparent)

;; Values that satisfy every constraint on a key: a list, '() for absent, or #f.
(define (solve-key e key constraints)
  (hash-ref! (env-memo e) (cons key constraints)
             (lambda ()
               (define kind (hash-ref (env-kinds e) key 'string))
               (define (find cs)
                 (if (eq? kind 'string)
                     (find-string cs (opts-max-states (env-options e)))
                     (find-point kind cs)))
               (define (quant? . qs) (lambda (c) (memq (con-quant c) qs)))
               (define cs (set->list constraints))
               (cond
                 [(not (ormap (quant? 'any 'ne-all) cs)) '()]
                 [(set-member? (env-multi e) key)
                  (define every (filter (quant? 'all 'ne-all) cs))
                  (define some (filter (quant? 'any 'opt-any) cs))
                  (define vs (if (null? some)
                                 (list (find every))
                                 (map (lambda (c) (find (list* c every))) some)))
                  (and (andmap values vs) (remove-duplicates vs))]
                 [else
                  (define v (find cs))
                  (and v (list v))]))))

;; A state maps a key to its set of constraints and is always satisfiable.
(define (assume e state a)
  (define key (atom-key a))
  (define old (hash-ref state key (set)))
  (define new (set-add old (atom-con a)))
  (cond [(eq? (set-count old) (set-count new)) state]
        [(solve-key e key new) (hash-set state key new)]
        [else #f]))

(define (assume* e state atoms)
  (for/fold ([st state]) ([a (in-list atoms)] #:break (not st)) (assume e st a)))

;; Clauses are disjunctions of atoms. Every atom mentions one key and keys are independent,
;; so a state that satisfies one atom of every clause is a model.
(define (solve e state clauses)
  (set-env-nodes! e (add1 (env-nodes e)))
  (when (> (env-nodes e) (opts-max-nodes (env-options e)))
    (undecided "the search needed more than ~a nodes" (opts-max-nodes (env-options e))))
  (define-values (open failed?)
    (for/fold ([open '()] [failed? #f]) ([cl (in-list clauses)] #:break failed?)
      (define live (filter (lambda (a) (assume e state a)) cl))
      (cond [(null? live) (values open #t)]
            [(ormap (lambda (a) (not (assume e state (negate a)))) live) (values open #f)]
            [else (values (cons live open) #f)])))
  (cond
    [failed? #f]
    [(null? open) state]
    [else
     (define pick (argmin length open))
     (define rest (remq pick open))
     (let loop ([lits pick] [st state])
       (cond
         [(or (null? lits) (not st)) #f]
         [else
          (define st* (assume e st (car lits)))
          (or (and st* (solve e st* rest))
              ;; Later branches may assume this literal is false.
              (loop (cdr lits) (assume e st (negate (car lits)))))]))]))

;; One way to satisfy an obligation: these atoms hold and these clauses hold.
(struct branch (tag atoms clauses) #:transparent)

;; choices: list of lists of branch, one branch taken from each.
(define (solve-choices e state choices clauses tags)
  (cond
    [(null? choices)
     (define st (solve e state clauses))
     (and st (cons st tags))]
    [else
     (for/or ([b (in-list (car choices))])
       (define st (assume* e state (branch-atoms b)))
       (and st (solve-choices e st (cdr choices) (append (branch-clauses b) clauses)
                              (cons (branch-tag b) tags))))]))

;; ---------------------------------------------------------------------------
;; Problem setup

(define (key-kinds statements)
  (define kinds (make-hash (list (cons 'action 'string) (cons 'resource 'string)
                                 (cons 'principal 'string))))
  (for* ([s (in-list statements)] [c (in-list (stmt-conds s))])
    (define fam (cnd-family c))
    (define key (cnd-key c))
    (cond
      [(eq? fam 'null) (void)]
      [(eq? (hash-ref kinds key fam) fam) (hash-set! kinds key fam)]
      [else (undecided "~a is compared as a ~a and as a ~a" (cnd-shown c) (hash-ref kinds key) fam)]))
  (for* ([s (in-list statements)] [c (in-list (stmt-conds s))])
    (unless (hash-has-key? kinds (cnd-key c)) (hash-set! kinds (cnd-key c) 'string)))
  kinds)

;; A key is multivalued when every comparison on it uses ForAllValues or ForAnyValue.
(define (multi-keys statements)
  (define-values (plain sets)
    (for*/fold ([plain (set)] [sets (set)])
               ([s (in-list statements)] [c (in-list (stmt-conds s))]
                #:unless (eq? (cnd-family c) 'null))
      (if (cnd-set c)
          (values plain (set-add sets (cnd-key c)))
          (values (set-add plain (cnd-key c)) sets))))
  (set-subtract sets plain))

(define PRINCIPAL-DOMAIN
  (let ([arn (append (lit "AWS:arn:aws") '(nc-star))])
    (define (acct mid tail) (append arn (lit mid) ACCOUNT (lit tail)))
    (list (append (acct ":iam::" ":user/") NONEMPTY)
          (append (acct ":iam::" ":role/") NONEMPTY)
          (acct ":iam::" ":root")
          (append (acct ":sts::" ":assumed-role/") NONEMPTY (lit "/") NONEMPTY)
          (append (acct ":sts::" ":federated-user/") NONEMPTY)
          (append (lit "Service:") NONEMPTY (lit ".amazonaws.com"))
          (append (lit "Federated:") NONEMPTY)
          (append (lit "CanonicalUser:") NONEMPTY)
          (lit "Anonymous"))))

(define (resource-domain statements lookup)
  (append
   (list (append (lit "arn:aws") '(nc-star) (lit ":") NONEMPTY (lit ":") '(star) (lit ":") '(star)
                 (lit ":") NONEMPTY)
         (lit "*"))
   ;; Short forms such as execute-api:/prod/* are resources in their own right.
   (for*/list ([s (in-list statements)] [p (in-list (stmt-parts s))]
               #:when (eq? (part-key p) 'resource)
               [v (in-list (part-values p))]
               #:unless (or (string-prefix? v "arn:") (string-prefix? v "*"))
               [t (in-value (template->tokens v 'glob (stmt-expand? s) lookup))]
               #:when t)
     t)))

;; Constraints that hold for every real request, whatever the policies say.
(define (base-state e statements lookup)
  (define options (env-options e))
  (define keys (remove-duplicates
                (append-map (lambda (s) (append (map part-key (stmt-parts s))
                                                (map cnd-key (stmt-conds s))))
                            statements)))
  (define present (append ALWAYS-PRESENT (map canonical-key (opts-present options))))
  (define (bool-only? key)
    (define ops (for*/list ([s (in-list statements)] [c (in-list (stmt-conds s))]
                            #:when (equal? (cnd-key c) key))
                  (cnd-op c)))
    (and (memq 'bool ops) (andmap (lambda (o) (memq o '(bool null))) ops)))
  (define known-actions
    (and (opts-actions options) (map (lambda (a) (lit (string-downcase a))) (opts-actions options))))
  (define atoms
    (append*
     (for/list ([k (in-list keys)])
       (define kind (hash-ref (env-kinds e) k))
       (case k
         [(action) (list (atom k (within (or known-actions
                                             (list (append NONEMPTY (lit ":") NONEMPTY))))))]
         [(resource) (list (atom k (within (resource-domain statements lookup))))]
         [(principal)
          (list (atom k (within (append PRINCIPAL-DOMAIN
                                        (principal-literals statements)))))]
         [else
          (append
           (if (member k present) (list (atom k (everything 'any kind))) '())
           (cond [(not (eq? kind 'string)) '()]
                 [(bool-only? k) (list (atom k (con 'all #t kind (list (lit "true") (lit "false")))))]
                 [else (list (atom k (con 'all #t kind (list NONEMPTY))))]))]))))
  (or (assume* e (hash) atoms) (undecided "no request satisfies the base assumptions")))

(define (principal-literals statements)
  (for*/list ([s (in-list statements)] [p (in-list (stmt-parts s))]
              #:when (eq? (part-key p) 'principal)
              [t (in-list (part-values p))]
              #:when (andmap char? t))
    t))

;; ---------------------------------------------------------------------------
;; Policy variables
;;
;; ${aws:username} ties a pattern to a context value. The solver treats keys as independent,
;; so each variable is fixed to a value first and the rest is solved exactly for that value.

(define (instantiate s fresh)
  (string-replace (string-replace s "*" fresh) "?" "x"))

(define (longest-question-run statements)
  (for*/fold ([n 0]) ([s (in-list statements)] [v (in-list (raw-strings s))])
    (max n (apply max 0 (map string-length (regexp-match* #rx"[?]+" v))))))

(define (raw-strings s)
  (append (append-map part-raw (filter (lambda (p) (eq? (part-key p) 'resource)) (stmt-parts s)))
          (append-map (lambda (c) (if (eq? (cnd-family c) 'string) (cnd-values c) '()))
                      (stmt-conds s))))

(define (variable-candidates key index statements)
  (define fresh
    (let ([base (format "example~a" index)])
      (string-append base (make-string (max 0 (- (add1 (longest-question-run statements))
                                                 (string-length base))) #\z))))
  (define compared
    (for*/list ([s (in-list statements)] [c (in-list (stmt-conds s))]
                #:when (and (equal? (cnd-key c) key) (eq? (cnd-family c) 'string))
                [v (in-list (cnd-values c))]
                #:when (or (not (stmt-expand? s)) (null? (variables-in v))))
      (instantiate v fresh)))
  ;; For home/${v}/* also try whatever other patterns put in that position: home/alice/*.
  (define strings (remove-duplicates (append-map raw-strings statements)))
  (define aligned
    (for*/list ([p (in-list strings)]
                [m (in-value (regexp-match #px"^([^*?$]*)\\$\\{([^},]*)[^}]*\\}(.?)" p))]
                #:when (and m (string=? (string-downcase (string-trim (caddr m))) key))
                [q (in-list strings)]
                #:when (and (not (string=? p q)) (string-prefix? q (cadr m))))
      (define rest (substring q (string-length (cadr m))))
      (define stop (cadddr m))
      (define cut (if (string=? stop "") rest (car (string-split (string-append rest " ") stop
                                                                 #:trim? #f))))
      (define v (string-trim cut))
      (and (not (string=? v "")) (not (regexp-match? #rx"[$]" v)) (instantiate v fresh))))
  ;; And the literal tail of patterns that open with a wildcard: */alice.
  (define tails
    (for*/list ([q (in-list strings)]
                [m (in-value (regexp-match #px"[*?][/:]?([^*?$]+)$" q))]
                #:when m)
      (cadr m)))
  ;; The fresh value is too long for any run of ?, so short ones are tried as well.
  (define short
    (for/list ([n (in-range 1 (add1 (min 3 (longest-question-run statements))))])
      (make-string n #\q)))
  (append (remove-duplicates (cons fresh (append compared (filter values aligned) tails short)))
          (list #f)))

;; -> (values assignments truncated?)
(define (assignments statements limit)
  (define keys
    (sort (remove-duplicates
           (append-map (lambda (s) (if (stmt-expand? s) (append-map variables-in (raw-strings s)) '()))
                       statements))
          string<?))
  (define per-key (for/list ([k (in-list keys)] [i (in-naturals 1)])
                    (map (lambda (v) (cons k v)) (variable-candidates k i statements))))
  (define total (apply * (map length per-key)))
  (define all
    (let loop ([ks per-key])
      (cond [(null? ks) (list (hash))]
            [else
             (define tails (loop (cdr ks)))
             (for/list ([pair (in-list (cartesian-product (car ks) tails))] [_ (in-range limit)])
               (hash-set (cadr pair) (caar pair) (cdar pair)))])))
  (values all (> total limit)))

;; ---------------------------------------------------------------------------
;; Linked keys
;;
;; aws:PrincipalArn and friends follow from who is calling. A witness that pairs an anonymous
;; caller with an organisation id is nonsense, so candidates are re-solved with these pinned.

(define IDENTITY-KEYS
  '("aws:principalarn" "aws:principalaccount" "aws:principaltype" "aws:username"
    "aws:principalisawsservice" "aws:principalservicename"))

(define (identity-key? k)
  (and (string? k)
       (or (member k IDENTITY-KEYS)
           (member k '("aws:principalorgid" "aws:principalorgpaths" "aws:userid"))
           (string-prefix? k "aws:principaltag/"))
       #t))

;; Values the identity keys must take for a principal. Keys not listed stay free.
(define (derived-identity p)
  (define (facts arn account type user)
    (hash "aws:principalarn" arn "aws:principalaccount" account "aws:principaltype" type
          "aws:username" user "aws:principalisawsservice" "false"
          "aws:principalservicename" #f))
  (define no-identity
    (hash "aws:principalorgid" #f "aws:principalorgpaths" #f "aws:userid" #f 'tags #f))
  (define (merge a b) (for/fold ([a a]) ([(k v) (in-hash b)]) (hash-set a k v)))
  (cond
    [(regexp-match #px"^AWS:(arn:[^:]+:iam::([0-9]{12}):user/(?:.*/)?([^/]+))$" p)
     => (lambda (m) (facts (cadr m) (caddr m) "User" (cadddr m)))]
    [(regexp-match #px"^AWS:(arn:[^:]+:iam::([0-9]{12}):role/.+)$" p)
     => (lambda (m) (facts (cadr m) (caddr m) "AssumedRole" #f))]
    [(regexp-match #px"^AWS:arn:([^:]+):sts::([0-9]{12}):assumed-role/([^/]+)/.+$" p)
     => (lambda (m) (facts (format "arn:~a:iam::~a:role/~a" (cadr m) (caddr m) (cadddr m))
                           (caddr m) "AssumedRole" #f))]
    [(regexp-match #px"^AWS:(arn:[^:]+:iam::([0-9]{12}):root)$" p)
     => (lambda (m) (facts (cadr m) (caddr m) "Account" #f))]
    [(string=? p "Anonymous") (merge (facts #f #f "Anonymous" #f) no-identity)]
    [(string-prefix? p "Service:")
     (merge (hash-set* (facts #f #f #f #f) "aws:principalisawsservice" "true"
                       "aws:principalservicename" (substring p 8))
            no-identity)]
    [else (hash)]))

(define (pin-atom e key v)
  (define kind (hash-ref (env-kinds e) key 'string))
  (atom key (if v (con 'any #t 'string (list (lit v))) (nothing 'all kind))))

(define (identity-pins e p keys)
  (define facts (derived-identity p))
  (for/list ([k (in-list keys)]
             #:when (or (hash-has-key? facts k)
                        (and (string-prefix? k "aws:principaltag/") (hash-has-key? facts 'tags))))
    (pin-atom e k (hash-ref facts k #f))))

(define (principal-candidates statements lookup)
  (define arns
    (for*/list ([s (in-list statements)] [c (in-list (stmt-conds s))]
                #:when (equal? (cnd-key c) "aws:principalarn")
                [v (in-list (cnd-values c))]
                #:unless (regexp-match? #rx"[$]" v))
      (define parts (string-split v ":" #:trim? #f))
      (define v* (if (= (length parts) 6)
                     (string-join (list-set parts 4 (string-replace (list-ref parts 4) "*"
                                                                    "111122223333")) ":")
                     v))
      (string-append "AWS:" (instantiate v* "example"))))
  ;; One account that no policy names, so an outsider is always among the candidates.
  (define named
    (string-join (for*/list ([s (in-list statements)] [p (in-list (stmt-parts s))]
                             #:when (eq? (part-key p) 'principal)
                             [v (in-list (part-raw p))])
                   v)))
  (define outsider
    (for/first ([n (in-range 111122223333 1000000000000)]
                #:unless (string-contains? named (number->string n)))
      (number->string n)))
  (define accounts
    (cons outsider
          (for*/list ([s (in-list statements)] [c (in-list (stmt-conds s))]
                      #:when (equal? (cnd-key c) "aws:principalaccount")
                      [v (in-list (cnd-values c))]
                      #:when (regexp-match? #px"^[0-9]{12}$" v))
            v)))
  (define users
    (remove-duplicates
     (append (list (or (lookup "aws:username") "example"))
             (for*/list ([s (in-list statements)] [c (in-list (stmt-conds s))]
                         #:when (equal? (cnd-key c) "aws:username")
                         [v (in-list (cnd-values c))]
                         #:unless (regexp-match? #rx"[$/]" v))
               (instantiate v "example")))))
  (remove-duplicates
   (append (map list->string (principal-literals statements))
           arns
           (append-map (lambda (a)
                         (append (map (lambda (u) (format "AWS:arn:aws:iam::~a:user/~a" a u)) users)
                                 (list (format "AWS:arn:aws:iam::~a:role/example" a)
                                       (format "AWS:arn:aws:sts::~a:assumed-role/example/session"
                                               a))))
                       (remove-duplicates accounts))
           '("Anonymous" "Service:example.amazonaws.com"))))

;; ---------------------------------------------------------------------------
;; Proofs

;; kind: 'widened or 'forbidden. because: text. linked?: #f when identity keys in the witness
;; could not be reconciled. risky: list of (action . reason) newly allowed.
(struct finding (kind statement because request before after linked? risky absent) #:transparent)
;; widened / narrowed / forbidden: lists of finding. notes, problems: strings.
(struct report (mode widened narrowed forbidden notes problems) #:transparent)

(define (allows ss) (filter (lambda (s) (eq? (stmt-effect s) 'allow)) ss))
(define (denies ss) (filter (lambda (s) (eq? (stmt-effect s) 'deny)) ss))

(define (state->request e st)
  (define (one k) (let ([v (and (hash-has-key? st k) (solve-key e k (hash-ref st k)))])
                    (and v (pair? v) (car v))))
  (define ctx
    (for/hash ([(k cs) (in-hash st)] #:when (string? k))
      (define kind (hash-ref (env-kinds e) k))
      (values k (map (lambda (v)
                       (case kind
                         [(string) v]
                         [(ip) (ip->text v)]
                         [else (if (string=? k "aws:currenttime") (epoch->text v) (number->text v))]))
                     (solve-key e k cs)))))
  (define action (one 'action))
  (request (one 'principal) (and action (hash-ref ACTION-CASE action action)) (one 'resource) ctx))

;; Finds, for each Allow in `target`, a request it lets through that also takes one branch of
;; `goal`, passes every boundary and hits no Deny.
;;   goal: (lookup atoms-of) -> list of branch
;;   expected?: request -> boolean, the replay check
(define (search-findings kind target goal boundaries everything-seen options
                         expected? before-of explain want-risks?)
  (define kinds (key-kinds everything-seen))
  (define multi (multi-keys everything-seen))
  (define-values (assigns truncated?)
    (assignments everything-seen (opts-max-assignments options)))
  (define memo (make-hash))
  (define problems '())
  (define (problem! fmt . args)
    (set! problems (cons (apply format fmt args) problems)))
  (define findings
    (for/list ([a (in-list (allows target))])
      (define e (env kinds multi memo options 0))
      ;; Everything that does not depend on the witness, once per variable assignment.
      (define (attempt assign extra)
        (define (lookup k) (hash-ref assign k #f))
        (define (atoms-of s) (statement-atoms s kinds lookup))
        (define base
          (assume* e (base-state e everything-seen lookup)
                   (for/list ([(k v) (in-hash assign)]
                              #:when (hash-has-key? kinds k))
                     (pin-atom e k v))))
        (define start (and base (assume* e base (append extra (atoms-of a)))))
        (define (refuse s) (map negate (atoms-of s)))
        (and start
             (solve-choices
              e start
              (cons (goal atoms-of)
                    (for/list ([b (in-list boundaries)])
                      (for/list ([s (in-list (allows b))]) (branch #f (atoms-of s) '()))))
              (append (map refuse (denies target))
                      (append-map (lambda (b) (map refuse (denies b))) boundaries))
              '())))
      ;; Variables that no condition mentions still have to appear in the replayed request.
      (define (finish assign sol)
        (define req (state->request e (car sol)))
        (define ctx (for/fold ([c (request-context req)]) ([(k v) (in-hash assign)])
                      (if (hash-has-key? c k) c (hash-set c k (if v (list v) '())))))
        (struct-copy request req [context ctx]))
      (define (action-pin act) (atom 'action (exactly (string-downcase act))))
      (define (service-pin act tail)
        (define svc (car (string-split act ":")))
        (atom 'resource (within (list (append (lit "arn:aws") '(nc-star)
                                              (lit (string-append ":" svc ":")) '(star)
                                              (lit tail))))))
      (define a-has-resource? (ormap (lambda (p) (eq? (part-key p) 'resource)) (stmt-parts a)))
      (define action-part (findf (lambda (p) (eq? (part-key p) 'action)) (stmt-parts a)))
      (define (could-act? act)
        (define hit? (for/or ([p (in-list (part-values action-part))])
                       (tokens-match? (template->tokens p 'glob #f void) (string-downcase act))))
        (and (eq? hit? (part-positive? action-part))
             (or (not (opts-actions options))
                 (member (string-downcase act) (map string-downcase (opts-actions options))))))
      ;; Replace a synthetic action by a familiar one when that still proves the point.
      (define (prettier assign extra sol)
        (or (for/or ([act (in-list (append FAMILIAR-ACTIONS (map car HIGH-RISK-ACTIONS)))]
                     #:when (could-act? act))
              (define pinned (cons (action-pin act) extra))
              (or (and a-has-resource?
                       (or (attempt assign (cons (service-pin act "example") pinned))
                           (attempt assign (cons (service-pin act "") pinned))))
                  (attempt assign pinned)))
            sol))
      ;; Re-solve with identity keys derived from the caller. -> (values solution linked? pins)
      (define (link assign sol)
        (define st (car sol))
        (define keys (filter identity-key? (hash-keys st)))
        (define has-principal? (hash-has-key? st 'principal))
        (define arn-value
          (let ([v (and (hash-has-key? st "aws:principalarn")
                        (solve-key e "aws:principalarn" (hash-ref st "aws:principalarn")))])
            (and v (pair? v) (string-append "AWS:" (car v)))))
        (cond
          [(or (null? keys) (and (not has-principal?) (null? (cdr keys)))) (values sol #t '())]
          [else
           (define first-try
             (if has-principal? (car (solve-key e 'principal (hash-ref st 'principal))) arn-value))
           (define cands
             (append (if first-try (list first-try) '())
                     (principal-candidates everything-seen (lambda (k) (hash-ref assign k #f)))))
           (define hit
             (for/or ([p (in-list cands)]
                      #:when (or has-principal? (string-prefix? p "AWS:arn:")))
               (define pins (append (if has-principal? (list (atom 'principal (exactly p))) '())
                                    (identity-pins e p keys)))
               (define s (attempt assign pins))
               (and s (cons s pins))))
           (if hit (values (car hit) #t (cdr hit)) (values sol #f '()))]))
      (define (risks)
        (for*/list ([r (in-list HIGH-RISK-ACTIONS)]
                    #:when (could-act? (car r))
                    #:when (for/or ([assign (in-list assigns)])
                             (define s (attempt assign (list (action-pin (car r)))))
                             (and s (let-values ([(s* linked? _) (link assign s)]) linked?))))
          r))
      (with-handlers ([exn:undecided?
                       (lambda (x)
                         (problem! "~a: ~a" (stmt-label a) (exn-message x))
                         #f)])
        ;; Prefer an assignment whose witness has a consistent caller.
        (define-values (assign sol linked? pins)
          (let loop ([as assigns] [backup #f])
            (cond
              [(null? as) (if backup
                              (values (car backup) (cdr backup) #f '())
                              (values #f #f #f '()))]
              [else
               (define s (attempt (car as) '()))
               (cond
                 [(not s) (loop (cdr as) backup)]
                 [else
                  (define-values (s* linked? pins) (link (car as) s))
                  (if linked?
                      (values (car as) s* #t pins)
                      (loop (cdr as) (or backup (cons (car as) s))))])])))
        (cond
          [(not sol) #f]
          [else
           (define best
             (if want-risks?
                 (with-handlers ([exn:undecided? (lambda (_) sol)]) (prettier assign pins sol))
                 sol))
           (define req (finish assign best))
           (cond
             [(not (expected? req))
              (problem! "~a: the replay evaluator rejected the witness, please report this"
                        (stmt-label a))
              #f]
             [else
              (finding kind a (explain (last (cdr best))) req (before-of req) (decide target req)
                       linked? (if want-risks? (risks) '())
                       (sort (for/list ([(k v) (in-hash (request-context req))] #:when (null? v)) k)
                             string<?))])]))))
  (values (filter values findings) (reverse problems)
          (append
           (if (and (pair? assigns) (positive? (hash-count (car assigns))))
               (list (format "policy variables were checked over ~a chosen value combinations, not over every string"
                             (length assigns)))
               '())
           (if truncated?
               (list (format "variable combinations were cut off at ~a" (length assigns)))
               '()))
          truncated?))

(define (check-shape sides)
  (define flags (remove-duplicates (append-map (lambda (s) (map has-principal? s)) sides)))
  (when (> (length flags) 1)
    (bad "one side is a resource policy with Principal and the other is not, they are not comparable")))

(define (shared-notes statements options)
  (define not-principal?
    (for*/or ([s (in-list statements)] [p (in-list (stmt-parts s))])
      (and (eq? (part-key p) 'principal) (not (part-positive? p)))))
  (define old-language
    (remove-duplicates
     (for*/list ([s (in-list statements)] #:unless (stmt-expand? s)
                 #:when (ormap (lambda (v) (regexp-match? #rx"[$]{" v)) (raw-strings s)))
       (stmt-doc s))))
  (append
   (if not-principal? '("NotPrincipal is matched literally, one identity at a time") '())
   (for/list ([d (in-list old-language)])
     (format "~a has no Version 2012-10-17, so its ${...} variables are plain text" d))))

;; Is there a request that `new` allows and `old` does not? Boundaries (SCPs, permissions
;; boundaries) must allow the request too and apply to both sides.
(define (prove-diff old new #:boundaries [boundaries '()] #:options [options DEFAULT-OPTS])
  (check-shape (list old new))
  (define seen (append old new (append* boundaries)))
  (define (inside? req) (andmap (lambda (b) (eq? (decide b req) 'allow)) boundaries))
  (define (direction from to risks?)
    (with-handlers ([exn:undecided? (lambda (x) (values '() (list (exn-message x)) '() #t))])
      (search-findings
       'widened to
       (lambda (atoms-of)
         (cons (branch 'uncovered '()
                       (map (lambda (s) (map negate (atoms-of s))) (allows from)))
               (for/list ([d (in-list (denies from))]) (branch d (atoms-of d) '()))))
       boundaries seen options
       (lambda (req) (and (eq? (decide to req) 'allow)
                          (not (eq? (decide from req) 'allow))
                          (inside? req)))
       (lambda (req) (decide from req))
       (lambda (tag)
         (if (stmt? tag)
             (format "~a used to deny it" (stmt-label tag))
             "no Allow in the old policy covers it"))
       risks?)))
  (define-values (wide problems notes cut?) (direction old new #t))
  (define-values (narrow narrow-problems _n _c) (direction new old #f))
  (report 'diff wide narrow '()
          (append (shared-notes seen options) notes
                  (map (lambda (p) (string-append "narrowing not decided: " p)) narrow-problems))
          (if (and cut? (null? wide) (null? problems))
              (list "not every combination of policy variables was tried")
              problems)))

;; Does `policy` allow any request matched by a Deny statement in `rules`?
(define (prove-forbidden rules policy #:boundaries [boundaries '()] #:options [options DEFAULT-OPTS])
  (when (null? (denies rules)) (bad "the forbid file has no Deny statement"))
  (when (and (ormap has-principal? rules) (pair? policy) (not (ormap has-principal? policy)))
    (bad "the forbid file names a Principal but the policy has none"))
  (define seen (append rules policy (append* boundaries)))
  (define-values (hits problems notes cut?)
    (with-handlers ([exn:undecided? (lambda (x) (values '() (list (exn-message x)) '() #t))])
      (search-findings
       'forbidden policy
       (lambda (atoms-of)
         (for/list ([d (in-list (denies rules))]) (branch d (atoms-of d) '())))
       boundaries seen options
       (lambda (req) (and (eq? (decide policy req) 'allow)
                          (eq? (decide (denies rules) req) 'explicit-deny)
                          (andmap (lambda (b) (eq? (decide b req) 'allow)) boundaries)))
       (lambda (req) 'forbidden)
       (lambda (tag) (format "~a forbids it" (stmt-label tag)))
       #t)))
  (report 'forbid '() '() hits (append (shared-notes seen options) notes)
          (if (and cut? (null? hits) (null? problems))
              (list "not every combination of policy variables was tried")
              problems)))

;; ---------------------------------------------------------------------------
;; Output

(define (verdict r)
  (cond [(pair? (report-forbidden r)) "FORBIDDEN ACCESS"]
        [(pair? (report-widened r)) "WIDENED"]
        [(pair? (report-problems r)) "UNDECIDED"]
        [(eq? (report-mode r) 'forbid) "NOTHING FORBIDDEN IS ALLOWED"]
        [(pair? (report-narrowed r)) "NARROWED"]
        [else "EQUIVALENT"]))

(define (render-request req absent)
  (append
   (if (request-principal req) (list (format "    principal  ~a" (request-principal req))) '())
   (list (format "    action     ~a" (request-action req)))
   (if (request-resource req) (list (format "    resource   ~a" (request-resource req))) '())
   (for/list ([k (in-list (sort (hash-keys (request-context req)) string<?))]
              #:unless (member k absent))
     (format "    context    ~a = ~a" k (string-join (hash-ref (request-context req) k) ", ")))
   (if (null? absent) '() (list (format "    absent     ~a" (string-join absent ", "))))))

(define (render-finding f)
  (append
   (list (format "  ~a" (stmt-label (finding-statement f)))
         (format "    because    ~a" (finding-because f)))
   (render-request (finding-request f) (finding-absent f))
   (if (eq? (finding-kind f) 'widened)
       (list (format "    replay     old ~a, new ~a" (finding-before f) (finding-after f)))
       (list (format "    replay     policy ~a" (finding-after f))))
   (if (finding-linked? f)
       '()
       (list "    caution    no consistent caller identity was found for this request, check it by hand"))
   (for/list ([r (in-list (finding-risky f))])
     (format "    high risk  ~a: ~a" (car r) (cdr r)))))

(define (render-text r)
  (string-join
   (append
    (list (verdict r))
    (append-map render-finding (append (report-forbidden r) (report-widened r)))
    (if (pair? (report-narrowed r))
        (cons "  access removed, for example:"
              (for/list ([f (in-list (report-narrowed r))])
                (define q (finding-request f))
                (format "    ~a on ~a (~a)" (request-action q) (or (request-resource q) "this role")
                        (stmt-label (finding-statement f)))))
        '())
    (map (lambda (p) (string-append "  undecided  " p)) (report-problems r))
    (map (lambda (n) (string-append "  note       " n)) (report-notes r)))
   "\n"))

(define (finding->jsexpr f)
  (define q (finding-request f))
  (hasheq 'kind (symbol->string (finding-kind f))
          'document (stmt-doc (finding-statement f))
          'statement (stmt-index (finding-statement f))
          'sid (or (stmt-sid (finding-statement f)) (json-null))
          'because (finding-because f)
          'consistentIdentity (finding-linked? f)
          'before (symbol->string (finding-before f))
          'after (symbol->string (finding-after f))
          'request (hasheq 'principal (or (request-principal q) (json-null))
                           'action (request-action q)
                           'resource (or (request-resource q) (json-null))
                           'context (for/hasheq ([(k v) (in-hash (request-context q))]
                                                 #:unless (null? v))
                                      (values (string->symbol k) v))
                           'absent (finding-absent f))
          'highRisk (for/list ([r (in-list (finding-risky f))])
                      (hasheq 'action (car r) 'reason (cdr r)))))

(define (report->jsexpr r)
  (hasheq 'mode (symbol->string (report-mode r))
          'verdict (string-downcase (verdict r))
          'widened (map finding->jsexpr (report-widened r))
          'narrowed (map finding->jsexpr (report-narrowed r))
          'forbidden (map finding->jsexpr (report-forbidden r))
          'undecided (report-problems r)
          'notes (report-notes r)))

(define FAIL-LEVELS '("any" "high-risk" "never"))

;; 0 clean, 1 findings at the chosen level, 3 undecided. A forbidden request always fails.
(define (exit-code-for reports fail-on)
  (define wide (append-map report-widened reports))
  (cond
    [(string=? fail-on "never") 0]
    [(ormap (lambda (r) (pair? (report-forbidden r))) reports) 1]
    [(and (string=? fail-on "any") (pair? wide)) 1]
    [(ormap (lambda (f) (pair? (finding-risky f))) wide) 1]
    [(ormap (lambda (r) (pair? (report-problems r))) reports) 3]
    [else 0]))

;; ---------------------------------------------------------------------------
;; Command line

(define (read-actions path)
  (define lines
    (with-handlers ([exn:fail:filesystem? (lambda (_) (bad "cannot read ~a" path))])
      (call-with-input-file path (lambda (in) (port->lines in)))))
  (define acts (for/list ([l (in-list (map string-trim lines))]
                          #:unless (or (string=? l "") (string-prefix? l "#")))
                 (unless (regexp-match? #px"^[A-Za-z0-9-]+:[A-Za-z0-9_-]+$" l)
                   (bad "~a: ~s is not an action name" path l))
                 l))
  (when (null? acts) (bad "~a lists no actions" path))
  acts)

(define (main argv)
  (define old '())
  (define new '())
  (define boundaries '())
  (define forbid '())
  (define present '())
  (define actions #f)
  (define json? #f)
  (define fail-on "any")
  (define max-nodes (opts-max-nodes DEFAULT-OPTS))
  (define (usage-error msg)
    (eprintf "error: ~a\n" msg)
    (exit 2))
  (with-handlers ([exn:bad-policy? (lambda (e) (usage-error (exn-message e)))]
                  [exn:fail:user? (lambda (e) (usage-error (exn-message e)))])
    (command-line
     #:program "IAMAccessWideningProver"
     #:argv argv
     #:multi
     [("--old") f "Policy before the change. Repeat to combine. \"none\" for no policy"
                (set! old (cons f old))]
     [("--new") f "Policy after the change. Repeat to combine. \"-\" for stdin"
                (set! new (cons f new))]
     [("--boundary") f "SCP or permissions boundary that also has to allow the request"
                     (set! boundaries (cons f boundaries))]
     [("--forbid") f "Policy whose Deny statements describe requests that must never be allowed"
                   (set! forbid (cons f forbid))]
     [("--assume-present") k "Condition key that every request carries"
                           (set! present (cons k present))]
     #:once-each
     [("--actions") f "File of real action names, one per line, that bounds the action space"
                    (set! actions f)]
     [("--fail-on") l "any (default), high-risk or never" (set! fail-on l)]
     [("--max-nodes") n "Search budget per statement" (set! max-nodes (string->number n))]
     [("--json") "Print one JSON object" (set! json? #t)]
     #:args () (void))
    (unless (member fail-on FAIL-LEVELS) (usage-error "--fail-on takes any, high-risk or never"))
    (unless (exact-positive-integer? max-nodes) (usage-error "--max-nodes takes a positive integer"))
    (when (null? new) (usage-error "--new is required"))
    (when (and (null? old) (null? forbid)) (usage-error "give --old, --forbid or both"))
    (define options (struct-copy opts DEFAULT-OPTS
                                 [max-nodes max-nodes]
                                 [actions (and actions (read-actions actions))]
                                 [present present]))
    (define (load-all paths) (append-map load-policy (reverse paths)))
    (define new-policy (load-all new))
    (define fences (map load-policy (reverse boundaries)))
    (define reports
      (append
       (if (null? old)
           '()
           (list (prove-diff (load-all old) new-policy #:boundaries fences #:options options)))
       (if (null? forbid)
           '()
           (list (prove-forbidden (load-all forbid) new-policy
                                  #:boundaries fences #:options options)))))
    (cond
      [json? (write-json (hasheq 'reports (map report->jsexpr reports))) (newline)]
      [else (for ([r (in-list reports)]) (displayln (render-text r)))])
    (exit (exit-code-for reports fail-on))))

(module+ main
  (main (current-command-line-arguments)))

(module+ test
  (require rackunit)
  (define (policy . statements)
    (parse-policy (string-append "{\"Version\":\"2012-10-17\",\"Statement\":["
                                 (string-join statements ",") "]}")
                  "p"))
  (define (st effect action resource [condition "{}"] [extra ""])
    (format "{\"Effect\":~s,\"Action\":~s,\"Resource\":~s,\"Condition\":~a~a}"
            effect action resource condition extra))
  (define (result old new #:b [b '()]) (verdict (prove-diff old new #:boundaries b)))
  (define (witness old new) (finding-request (car (report-widened (prove-diff old new)))))
  (define B "arn:aws:s3:::b/*")
  (define all-s3 (st "Allow" "s3:*" "*"))

  ;; Wildcards, case and splitting one statement into several.
  (define get (policy (st "Allow" "s3:GetObject" B)))
  (check-equal? (result get get) "EQUIVALENT")
  (check-equal? (result get (policy (st "Allow" "S3:getobject" B))) "EQUIVALENT")
  (check-equal? (result get (policy (st "Allow" "s3:Get*" B))) "WIDENED")
  (check-equal? (result (policy (st "Allow" "s3:Get*" B)) get) "NARROWED")
  (check-equal? (result get (policy (st "Allow" "s3:GetObject" "arn:aws:s3:::b*"))) "WIDENED")
  (check-equal? (result (policy (st "Allow" "s3:*" "arn:aws:s3:::*"))
                        (policy (st "Allow" "s3:Put*" B) (st "Allow" "s3:Get*" B)))
                "NARROWED")
  (check-equal? (result '() get) "WIDENED")
  (check-equal? (result get '()) "NARROWED")

  ;; Dropping a Deny and moving a Deny into NotAction.
  (define deny-delete (st "Deny" "s3:Delete*" "*"))
  (check-equal? (result (policy all-s3 deny-delete) (policy all-s3)) "WIDENED")
  (check-regexp-match #rx"used to deny it"
                      (finding-because (car (report-widened
                                             (prove-diff (policy all-s3 deny-delete)
                                                         (policy all-s3))))))
  (check-equal? (result (policy (st "Allow" "*" "*") deny-delete)
                        (policy "{\"Effect\":\"Allow\",\"NotAction\":\"s3:Delete*\",\"Resource\":\"*\"}"))
                "EQUIVALENT")

  ;; Missing keys: BoolIfExists to Bool in a Deny lets a request with no MFA key through.
  (define (mfa op) (policy (st "Allow" "iam:*" "*")
                           (st "Deny" "*" "*" (format "{~s:{\"aws:MultiFactorAuthPresent\":\"false\"}}" op))))
  (define mfa-report (prove-diff (mfa "BoolIfExists") (mfa "Bool")))
  (check-equal? (verdict mfa-report) "WIDENED")
  (check-equal? (finding-absent (car (report-widened mfa-report))) '("aws:multifactorauthpresent"))
  (check-not-false (assoc "iam:PassRole" (finding-risky (car (report-widened mfa-report)))))
  ;; SecureTransport is always there, so these two are the same rule.
  (check-equal? (result (policy (st "Allow" "s3:*" "*" "{\"Bool\":{\"aws:SecureTransport\":\"true\"}}"))
                        (policy all-s3 (st "Deny" "*" "*" "{\"Bool\":{\"aws:SecureTransport\":\"false\"}}")))
                "EQUIVALENT")

  ;; Set operators: ForAllValues passes when the key is missing.
  (define (tags op) (policy (st "Allow" "ec2:CreateTags" "*" (format "{~s:{\"aws:TagKeys\":[\"env\",\"team\"]}}" op))))
  (check-equal? (result (tags "ForAnyValue:StringEquals") (tags "ForAllValues:StringEquals")) "WIDENED")
  (define mixed (hash-ref (request-context (witness (tags "ForAllValues:StringEquals")
                                                    (tags "ForAnyValue:StringEquals")))
                          "aws:tagkeys"))
  (check-equal? (length mixed) 2 "one good value and one stray value")
  (check-not-false (member "env" mixed))

  ;; Numbers, dates and addresses.
  (define (num op v) (policy (st "Allow" "s3:ListBucket" "*" (format "{~s:{\"s3:max-keys\":~s}}" op v))))
  (check-equal? (result (num "NumericLessThanEquals" "10") (num "NumericLessThan" "10")) "NARROWED")
  (check-equal? (result (num "NumericLessThan" "10") (num "NumericLessThanEquals" "10")) "WIDENED")
  (define (until v) (policy (st "Allow" "s3:*" "*" (format "{\"DateLessThan\":{\"aws:CurrentTime\":~s}}" v))))
  (check-equal? (result (until "2027-01-01T00:00:00Z") (until "2027-01-01T05:30:00+05:30")) "EQUIVALENT")
  (check-equal? (result (until "2027-01-01T00:00:00Z") (until "2027-01-02T00:00:00Z")) "WIDENED")
  (define (from-ip . v) (policy (st "Allow" "s3:*" "*" (format "{\"IpAddress\":{\"aws:SourceIp\":[~a]}}"
                                                              (string-join (map (lambda (x) (format "~s" x)) v) ",")))))
  (check-equal? (result (from-ip "10.0.0.0/23") (from-ip "10.0.0.0/24" "10.0.1.0/24")) "EQUIVALENT")
  (check-equal? (result (from-ip "10.0.0.0/24") (from-ip "10.0.0.0/23")) "WIDENED")
  (check-equal? (result (from-ip "2001:db8::/32") (from-ip "2001:db8:1::/48")) "NARROWED")
  (check-exn exn:bad-policy? (lambda () (from-ip "10.0.0.300")))
  (check-equal? (parse-date "2000-02-29") 951782400)
  (check-equal? (epoch->text 951782400) "2000-02-29T00:00:00Z")
  (check-exn exn:bad-policy? (lambda () (parse-date "2026-02-30")))

  ;; Policy variables.
  (define home (policy (st "Allow" "s3:*" "arn:aws:s3:::home/${aws:username}/*")))
  (define all-homes (policy (st "Allow" "s3:*" "arn:aws:s3:::home/*")))
  (check-equal? (result home home) "EQUIVALENT")
  (check-equal? (result home all-homes) "WIDENED")
  (check-equal? (result all-homes home) "NARROWED")
  (check-equal? (result (policy (st "Allow" "s3:*" "arn:aws:s3:::home/${aws:username}/*")
                                (st "Deny" "s3:*" "arn:aws:s3:::home/alice/*"))
                        home)
                "WIDENED")
  (check-exn #rx"Render Terraform" (lambda () (policy (st "Allow" "s3:*" "${aws_s3_bucket.b.arn}/*"))))

  ;; Principals.
  (define (who p [condition "{}"])
    (policy (format "{\"Effect\":\"Allow\",\"Principal\":~a,\"Action\":\"sts:AssumeRole\",\"Condition\":~a}"
                    p condition)))
  (define root "{\"AWS\":\"arn:aws:iam::111122223333:root\"}")
  (define role "{\"AWS\":\"arn:aws:iam::111122223333:role/app/deploy\"}")
  (check-equal? (result (who root) (who "{\"AWS\":\"111122223333\"}"))
                "WIDENED" "a bare account id is not tied to one partition")
  (check-equal? (result (who root) (who role)) "NARROWED")
  (check-equal? (result (who role) (who root)) "WIDENED")
  (check-equal? (result (who role) (who "{\"AWS\":\"arn:aws:sts::111122223333:assumed-role/deploy/ci\"}"))
                "NARROWED")
  (check-equal? (request-principal (witness (who root) (who "\"*\""))) "Anonymous")
  (define org (prove-diff (who root) (who "\"*\"" "{\"StringEquals\":{\"aws:PrincipalOrgID\":\"o-example\"}}")))
  (check-true (finding-linked? (car (report-widened org))))
  (check-false (equal? (request-principal (finding-request (car (report-widened org)))) "Anonymous"))
  (check-exn exn:bad-policy? (lambda () (prove-diff get (who root))))

  ;; Boundaries and forbidden access.
  (check-equal? (result get (policy (st "Allow" "*" "*")) #:b (list get)) "EQUIVALENT")
  (define rules (policy (st "Deny" "iam:PassRole" "*")))
  (check-equal? (verdict (prove-forbidden rules (policy (st "Allow" "iam:Pass*" "*")))) "FORBIDDEN ACCESS")
  (check-equal? (verdict (prove-forbidden rules all-homes)) "NOTHING FORBIDDEN IS ALLOWED")

  ;; Fail closed.
  (check-exn #rx"duplicate key" (lambda () (parse-policy "{\"Statement\":[],\"Statement\":[]}")))
  (check-exn #rx"unknown element" (lambda () (policy "{\"Effect\":\"Allow\",\"Action\":\"*\",\"Resource\":\"*\",\"Conditions\":{}}")))
  (check-exn #rx"unknown condition" (lambda () (policy (st "Allow" "*" "*" "{\"StringMatches\":{\"a:b\":\"c\"}}"))))
  (define tiny (prove-diff get (policy (st "Allow" "s3:Get*" B))
                           #:options (struct-copy opts DEFAULT-OPTS [max-nodes 0])))
  (check-equal? (verdict tiny) "UNDECIDED")
  (check-equal? (exit-code-for (list tiny) "any") 3)
  (check-equal? (exit-code-for (list mfa-report) "high-risk") 1)
  (check-equal? (exit-code-for (list (prove-diff get get)) "any") 0)
  (check-equal? (length (parse-policy "{\"PolicyVersion\":{\"Document\":\"%7B%22Statement%22%3A%5B%5D%7D\"}}")) 0)
  (check-equal? (length (parse-policy "{\"Policy\":\"{\\\"Statement\\\":[]}\"}")) 0)

  ;; Cross check against brute force: if any of the sampled requests is newly allowed, the
  ;; solver has to report widening, and it may never build a witness the evaluator rejects.
  (define gen (make-pseudo-random-generator))
  (parameterize ([current-pseudo-random-generator gen])
    (random-seed 20261221)
    (define (pick xs) (list-ref xs (random (length xs))))
    (define actions '("s3:*" "s3:Get*" "s3:GetObject" "s3:PutObject" "s3:?etObject" "*"))
    (define resources '("*" "arn:aws:s3:::a*" "arn:aws:s3:::*/x" "arn:aws:s3:::a/?" "arn:aws:s3:::a/x"))
    (define (random-condition)
      (pick (list "{}" "{}"
                  (format "{~s:{\"aws:TagKeys\":[~s,~s]}}"
                          (pick '("ForAllValues:StringLike" "ForAnyValue:StringLike"
                                  "ForAnyValue:StringNotLike" "ForAnyValue:StringEqualsIfExists"))
                          (pick '("k1" "k2")) (pick '("k*" "z")))
                  (format "{~s:{\"s3:max-keys\":~s},\"Null\":{\"aws:TagKeys\":~s}}"
                          (pick '("NumericLessThan" "NumericNotEquals" "NumericGreaterThanIfExists"))
                          (pick '("5" "10")) (pick '("true" "false"))))))
    (define (random-policy)
      (apply policy (for/list ([_ (add1 (random 3))])
                      (st (pick '("Allow" "Allow" "Deny")) (pick actions) (pick resources)
                          (random-condition)))))
    (define requests
      (for*/list ([a '("s3:GetObject" "s3:SetObject" "s3:PutObject" "s3:List" "ec2:Run")]
                  [r '("*" "arn:aws:s3:::a/x" "arn:aws:s3:::a/q" "arn:aws:s3:::b/x" "arn:aws:s3:::c")]
                  [t '(() ("k1") ("k2" "q") ("z"))]
                  [m '(() ("4") ("7") ("11"))])
        (request #f a r (hash "aws:tagkeys" t "s3:max-keys" m))))
    (for ([_ 150])
      (define old (random-policy))
      (define new (random-policy))
      (define r (prove-diff old new))
      (check-equal? (report-problems r) '())
      (when (for/or ([q (in-list requests)])
              (and (eq? (decide new q) 'allow) (not (eq? (decide old q) 'allow))))
        (check-true (pair? (report-widened r)))))))
