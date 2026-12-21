with Ada.Characters.Handling;
with Ada.Characters.Latin_1;
with Ada.Command_Line;
with Ada.Containers.Indefinite_Hashed_Maps;
with Ada.Containers.Indefinite_Vectors;
with Ada.Containers.Ordered_Maps;
with Ada.Containers.Vectors;
with Ada.Directories;
with Ada.Exceptions;
with Ada.Strings.Fixed;
with Ada.Strings.Hash;
with Ada.Strings.Unbounded;
with Ada.Text_IO;
with Ada.Unchecked_Deallocation;

--  Proves a worst case stack bound for every task and interrupt stack of a
--  firmware image from the call graph files GCC writes with
--  -fcallgraph-info=su,da. See README.md for the policy grammar, the
--  recursion bound and the interrupt model.

procedure WorstCaseStackAuditor is

   use Ada.Strings.Unbounded;
   use Ada.Text_IO;
   use type Ada.Containers.Count_Type;

   Input_Error : exception;
   Usage_Error : exception;

   subtype Amount is Long_Long_Integer;

   --  Every byte figure saturates here so a huge recursion bound multiplied
   --  by a huge frame cannot wrap around and come out looking small.
   Depth_Limit : constant Amount := 10 ** 15;

   Max_Directory_Depth : constant := 64;
   Max_Policy_Tokens   : constant := 4_096;
   Max_Recursion_Bound : constant := 1_000_000;
   Max_Listed_Gaps     : constant := 40;
   Max_Cluster_Names   : constant := 6;

   Indirect_Title : constant String := "__indirect_call";

   Exit_Proven     : constant := 0;
   Exit_Over       : constant := 1;
   Exit_Usage      : constant := 2;
   Exit_Incomplete : constant := 3;

   function U (Text : String) return Unbounded_String
     renames To_Unbounded_String;
   function Str (Value : Unbounded_String) return String renames To_String;

   function Trim (Text : String) return String is
     (Ada.Strings.Fixed.Trim (Text, Ada.Strings.Both));

   function Img (Value : Amount) return String is
     (Trim (Amount'Image (Value)));

   function Img (Value : Integer) return String is
     (Trim (Integer'Image (Value)));

   function Add (Left, Right : Amount) return Amount is
     (if Left >= Depth_Limit - Right then Depth_Limit else Left + Right);

   function Mul (Left, Right : Amount) return Amount is
     (if Left = 0 or else Right = 0 then 0
      elsif Left > Depth_Limit / Right then Depth_Limit
      else Left * Right);

   ---------------------------------------------------------------------
   --  Call graph model
   ---------------------------------------------------------------------

   type Node_Kind is (Defined, External, Placeholder);
   type Frame_Class is (Static, Bounded, Dynamic);

   type Edge_Rec is record
      Target : Positive;
      Site   : Unbounded_String;
   end record;

   package Edge_Vectors is new Ada.Containers.Vectors (Positive, Edge_Rec);

   type Node_Rec is record
      Title       : Unbounded_String;
      Display     : Unbounded_String;
      Location    : Unbounded_String;
      Kind        : Node_Kind := External;
      Frame       : Amount := 0;
      Frame_Known : Boolean := False;
      Class       : Frame_Class := Static;
      Dyn_Bounded : Boolean := False;
      Copies      : Natural := 0;
      Divergent   : Boolean := False;
      Is_Thunk    : Boolean := False;
      Assumed     : Amount := 0;
      Has_Assumed : Boolean := False;
      Rec_Bound   : Natural := 0;
      Rec_Line    : Natural := 0;
      Callers     : Natural := 0;
      Edges       : Edge_Vectors.Vector;
   end record;

   package Node_Vectors is new Ada.Containers.Vectors (Positive, Node_Rec);
   package Index_Maps is new Ada.Containers.Indefinite_Hashed_Maps
     (Key_Type        => String,
      Element_Type    => Integer,
      Hash            => Ada.Strings.Hash,
      Equivalent_Keys => "=");
   package String_Vectors is new Ada.Containers.Indefinite_Vectors
     (Positive, String);
   package String_Sorting is new String_Vectors.Generic_Sorting;
   package Int_Vectors is new Ada.Containers.Vectors (Positive, Positive);
   package Int_Sorting is new Int_Vectors.Generic_Sorting;

   Nodes         : Node_Vectors.Vector;
   Title_Index   : Index_Maps.Map;
   Display_Index : Index_Maps.Map;
   Scoped_Index  : Index_Maps.Map;
   Ambiguous     : constant Integer := -1;

   Files_Loaded    : Natural := 0;
   Edge_Total      : Natural := 0;
   Divergent_Total : Natural := 0;
   Warnings        : String_Vectors.Vector;

   procedure Warn (Text : String) is
   begin
      Warnings.Append (Text);
   end Warn;

   ---------------------------------------------------------------------
   --  Policy model
   ---------------------------------------------------------------------

   type Rule_Kind is
     (Entry_Rule, Isr_Rule, Extern_Rule, Cut_Rule, Indirect_Rule,
      Recursion_Rule, Dynamic_Rule, Bind_Rule);

   type Rule_Rec is record
      Kind      : Rule_Kind := Entry_Rule;
      Name      : Unbounded_String;
      Value     : Amount := 0;
      Has_Value : Boolean := False;
      Extra     : String_Vectors.Vector;
      Origin    : Unbounded_String;
      Line      : Natural := 0;
      Used      : Natural := 0;
   end record;

   package Rule_Vectors is new Ada.Containers.Vectors (Positive, Rule_Rec);

   type Interrupt_Mode is (Shared_Stack, Own_Stack);

   Rules              : Rule_Vectors.Vector;
   Call_Overhead      : Amount := 0;
   Exception_Frame    : Amount := 0;
   Context_Save       : Amount := 0;
   Margin_Percent     : Amount := 0;
   Extern_Default     : Amount := 0;
   Has_Extern_Default : Boolean := False;
   Mode               : Interrupt_Mode := Shared_Stack;
   Interrupt_Budget   : Amount := 0;
   Has_Int_Budget     : Boolean := False;
   Policy_Path        : Unbounded_String;

   ---------------------------------------------------------------------
   --  Command line
   ---------------------------------------------------------------------

   type Output_Format is (Text_Format, Json_Format);

   Format           : Output_Format := Text_Format;
   Top_Count        : Natural := 10;
   Allow_Incomplete : Boolean := False;
   Input_Paths      : String_Vectors.Vector;

   ---------------------------------------------------------------------
   --  Small text helpers
   ---------------------------------------------------------------------

   function Has_Wildcard (Pattern : String) return Boolean is
     (for some C of Pattern => C = '*' or else C = '?');

   --  Iterative glob with a single backtrack point, so a hostile pattern
   --  such as "*a*a*a*a" cannot go exponential on a long symbol name.
   function Glob (Pattern, Text : String) return Boolean is
      P      : Natural := Pattern'First;
      T      : Natural := Text'First;
      Star_P : Natural := 0;
      Star_T : Natural := 0;
   begin
      while T <= Text'Last loop
         if P <= Pattern'Last
           and then (Pattern (P) = '?' or else Pattern (P) = Text (T))
         then
            P := P + 1;
            T := T + 1;
         elsif P <= Pattern'Last and then Pattern (P) = '*' then
            Star_P := P;
            Star_T := T;
            P := P + 1;
         elsif Star_P /= 0 then
            P := Star_P + 1;
            Star_T := Star_T + 1;
            T := Star_T;
         else
            return False;
         end if;
      end loop;
      while P <= Pattern'Last and then Pattern (P) = '*' loop
         P := P + 1;
      end loop;
      return P > Pattern'Last;
   end Glob;

   function Parse_Amount (Text : String; What : String) return Amount is
      Result : Amount := 0;
      Last   : Natural := Text'Last;
      Scale  : Amount := 1;
   begin
      if Text'Length = 0 then
         raise Input_Error with What & ": empty number";
      end if;
      case Text (Last) is
         when 'k' | 'K' =>
            Scale := 1_024;
            Last := Last - 1;
         when 'm' | 'M' =>
            Scale := 1_024 * 1_024;
            Last := Last - 1;
         when others =>
            null;
      end case;
      if Last < Text'First then
         raise Input_Error with What & ": '" & Text & "' is not a number";
      end if;
      for C of Text (Text'First .. Last) loop
         if C not in '0' .. '9' then
            raise Input_Error with What & ": '" & Text
              & "' is not a byte count (digits with optional K or M)";
         end if;
         Result := Result * 10 + Amount (Character'Pos (C) - 48);
         if Result > Depth_Limit then
            raise Input_Error with What & ": '" & Text & "' is too large";
         end if;
      end loop;
      Result := Mul (Result, Scale);
      if Result >= Depth_Limit then
         raise Input_Error with What & ": '" & Text & "' is too large";
      end if;
      return Result;
   end Parse_Amount;

   function Json_Text (Text : String) return String is
      Hex    : constant String := "0123456789abcdef";
      Result : Unbounded_String := U ("""");
   begin
      for C of Text loop
         case C is
            when '"' =>
               Append (Result, "\""");
            when '\' =>
               Append (Result, "\\");
            when Character'Val (0) .. Character'Val (31) =>
               Append (Result, "\u00");
               Append (Result, Hex (Character'Pos (C) / 16 + 1));
               Append (Result, Hex (Character'Pos (C) mod 16 + 1));
            when others =>
               Append (Result, C);
         end case;
      end loop;
      Append (Result, '"');
      return Str (Result);
   end Json_Text;

   function Pad_Left (Text : String; Width : Natural) return String is
     (if Text'Length >= Width then Text
      else Ada.Strings.Fixed."*" (Width - Text'Length, ' ') & Text);

   function Pad_Right (Text : String; Width : Natural) return String is
     (if Text'Length >= Width then Text
      else Text & Ada.Strings.Fixed."*" (Width - Text'Length, ' '));

   ---------------------------------------------------------------------
   --  Loading GCC .ci files (VCG syntax)
   ---------------------------------------------------------------------

   function Intern (Title : String) return Positive is
      Position : constant Index_Maps.Cursor := Title_Index.Find (Title);
      Fresh    : Node_Rec;
   begin
      if Index_Maps.Has_Element (Position) then
         return Index_Maps.Element (Position);
      end if;
      Fresh.Title := U (Title);
      Fresh.Display := U (Title);
      if Title = Indirect_Title then
         Fresh.Kind := Placeholder;
         Fresh.Display := U ("<indirect call>");
      end if;
      Nodes.Append (Fresh);
      Title_Index.Insert (Title, Nodes.Last_Index);
      return Nodes.Last_Index;
   end Intern;

   procedure Add_Edge (From, To : Positive; Site : String) is
   begin
      for E of Nodes (From).Edges loop
         if E.Target = To then
            return;
         end if;
      end loop;
      Nodes (From).Edges.Append (Edge_Rec'(Target => To, Site => U (Site)));
   end Add_Edge;

   --  Reads one `key: value` pair from a VCG record. Values are either a
   --  quoted string with backslash escapes or a bare word.
   procedure Next_Attribute
     (Line  : String;
      Pos   : in out Natural;
      Key   : out Unbounded_String;
      Value : out Unbounded_String;
      Found : out Boolean)
   is
      Start : Natural;
   begin
      Key := Null_Unbounded_String;
      Value := Null_Unbounded_String;
      Found := False;
      while Pos <= Line'Last and then Line (Pos) = ' ' loop
         Pos := Pos + 1;
      end loop;
      if Pos > Line'Last or else Line (Pos) = '}' then
         return;
      end if;
      Start := Pos;
      while Pos <= Line'Last
        and then Line (Pos) /= ':'
        and then Line (Pos) /= ' '
      loop
         Pos := Pos + 1;
      end loop;
      Key := U (Line (Start .. Pos - 1));
      while Pos <= Line'Last and then Line (Pos) = ' ' loop
         Pos := Pos + 1;
      end loop;
      if Pos > Line'Last or else Line (Pos) /= ':' then
         raise Input_Error with "expected ':' after '" & Str (Key) & "'";
      end if;
      Pos := Pos + 1;
      while Pos <= Line'Last and then Line (Pos) = ' ' loop
         Pos := Pos + 1;
      end loop;
      if Pos > Line'Last then
         raise Input_Error with "missing value for '" & Str (Key) & "'";
      end if;
      if Line (Pos) = '"' then
         Pos := Pos + 1;
         loop
            if Pos > Line'Last then
               raise Input_Error with
                 "unterminated string for '" & Str (Key) & "'";
            end if;
            exit when Line (Pos) = '"';
            if Line (Pos) = '\' and then Pos < Line'Last then
               Pos := Pos + 1;
               if Line (Pos) = 'n' then
                  Append (Value, Ada.Characters.Latin_1.LF);
               else
                  Append (Value, Line (Pos));
               end if;
            else
               Append (Value, Line (Pos));
            end if;
            Pos := Pos + 1;
         end loop;
         Pos := Pos + 1;
      else
         Start := Pos;
         while Pos <= Line'Last
           and then Line (Pos) /= ' '
           and then Line (Pos) /= '}'
         loop
            Pos := Pos + 1;
         end loop;
         Value := U (Line (Start .. Pos - 1));
      end if;
      Found := True;
   end Next_Attribute;

   --  A definition label reads: name LF location LF "N bytes (class)" LF
   --  "K dynamic objects" followed by one line per dynamic object.
   procedure Absorb_Definition (Index : Positive; Label : String) is
      LF        : constant Character := Ada.Characters.Latin_1.LF;
      Lines     : String_Vectors.Vector;
      Start     : Natural := Label'First;
      Frame     : Amount := 0;
      Known     : Boolean := False;
      Class     : Frame_Class := Static;
      Bytes_Tag : constant String := " bytes (";
   begin
      for I in Label'Range loop
         if Label (I) = LF then
            Lines.Append (Label (Start .. I - 1));
            Start := I + 1;
         end if;
      end loop;
      Lines.Append (Label (Start .. Label'Last));

      for L in 2 .. Lines.Last_Index loop
         declare
            Text : constant String := Lines (L);
            Cut  : constant Natural :=
              Ada.Strings.Fixed.Index (Text, Bytes_Tag);
         begin
            if Cut > Text'First
              and then (for all C of Text (Text'First .. Cut - 1) =>
                          C in '0' .. '9')
            then
               Frame := Parse_Amount
                 (Text (Text'First .. Cut - 1), "frame size");
               Known := True;
               declare
                  Rest : constant String :=
                    Text (Cut + Bytes_Tag'Length .. Text'Last);
               begin
                  if Ada.Strings.Fixed.Index (Rest, "bounded") > 0 then
                     Class := Bounded;
                  elsif Ada.Strings.Fixed.Index (Rest, "dynamic") > 0 then
                     Class := Dynamic;
                  else
                     Class := Static;
                  end if;
               end;
               exit;
            end if;
         end;
      end loop;

      declare
         N : Node_Rec renames Nodes (Index);
      begin
         if N.Kind = Placeholder then
            return;
         end if;
         if N.Kind = Defined and then N.Copies > 0 then
            --  The same symbol defined in several translation units: an
            --  inline, a template or two builds of one file. Keeping the
            --  largest frame and the union of the edges is always sound.
            if Known and then N.Frame_Known and then Frame /= N.Frame
              and then not N.Divergent
            then
               N.Divergent := True;
               Divergent_Total := Divergent_Total + 1;
            end if;
         else
            N.Kind := Defined;
            N.Display := U (Lines (1));
            if Lines.Last_Index >= 2 then
               N.Location := U (Lines (2));
            end if;
         end if;
         N.Copies := N.Copies + 1;
         if Known then
            N.Frame := (if N.Frame_Known then Amount'Max (N.Frame, Frame)
                        else Frame);
            N.Frame_Known := True;
            if Class = Dynamic or else N.Class = Dynamic then
               N.Class := Dynamic;
            elsif Class = Bounded or else N.Class = Bounded then
               N.Class := Bounded;
            end if;
         end if;
      end;
   end Absorb_Definition;

   procedure Absorb_Reference (Index : Positive; Label : String) is
      LF  : constant Character := Ada.Characters.Latin_1.LF;
      Cut : constant Natural := Ada.Strings.Fixed.Index (Label, (1 => LF));
      N   : Node_Rec renames Nodes (Index);
   begin
      if N.Kind /= External or else Length (N.Location) > 0 then
         return;
      end if;
      if Cut > 0 then
         N.Display := U (Label (Label'First .. Cut - 1));
         N.Location := U (Label (Cut + 1 .. Label'Last));
      elsif Label'Length > 0 then
         N.Display := U (Label);
      end if;
   end Absorb_Reference;

   procedure Load_File (Path : String) is
      File        : File_Type;
      Line_Number : Natural := 0;
      Saw_Graph   : Boolean := False;

      procedure Parse_Record (Line : String; Body_Start : Natural;
                              Is_Node : Boolean)
      is
         Pos    : Natural := Body_Start;
         Key    : Unbounded_String;
         Value  : Unbounded_String;
         Found  : Boolean;
         Title  : Unbounded_String;
         Label  : Unbounded_String;
         Source : Unbounded_String;
         Target : Unbounded_String;
         Shape  : Unbounded_String;
      begin
         loop
            Next_Attribute (Line, Pos, Key, Value, Found);
            exit when not Found;
            if Key = "title" then
               Title := Value;
            elsif Key = "label" then
               Label := Value;
            elsif Key = "sourcename" then
               Source := Value;
            elsif Key = "targetname" then
               Target := Value;
            elsif Key = "shape" then
               Shape := Value;
            end if;
         end loop;
         if Is_Node then
            if Length (Title) = 0 then
               raise Input_Error with "node without a title";
            end if;
            declare
               Index : constant Positive := Intern (Str (Title));
            begin
               if Shape = "ellipse" then
                  Absorb_Reference (Index, Str (Label));
               else
                  Absorb_Definition (Index, Str (Label));
               end if;
            end;
         else
            if Length (Source) = 0 or else Length (Target) = 0 then
               raise Input_Error with "edge without both endpoints";
            end if;
            declare
               From : constant Positive := Intern (Str (Source));
               To   : constant Positive := Intern (Str (Target));
            begin
               Add_Edge (From, To, Str (Label));
            end;
         end if;
      end Parse_Record;

   begin
      begin
         Open (File, In_File, Path);
      exception
         when others =>
            raise Input_Error with "cannot open " & Path;
      end;
      begin
         while not End_Of_File (File) loop
            declare
               Raw  : constant String := Get_Line (File);
               Line : constant String :=
                 Trim ((if Raw'Length > 0
                          and then Raw (Raw'Last) = Ada.Characters.Latin_1.CR
                        then Raw (Raw'First .. Raw'Last - 1) else Raw));
               Open_At : constant Natural :=
                 Ada.Strings.Fixed.Index (Line, "{");
            begin
               Line_Number := Line_Number + 1;
               if Line'Length = 0 or else Line = "}" then
                  null;
               elsif Ada.Strings.Fixed.Head (Line, 6) = "graph:" then
                  Saw_Graph := True;
               elsif Open_At = 0 then
                  raise Input_Error with "not a VCG record";
               elsif Ada.Strings.Fixed.Head (Line, 5) = "node:" then
                  Parse_Record (Line, Open_At + 1, Is_Node => True);
               elsif Ada.Strings.Fixed.Head (Line, 5) = "edge:" then
                  Parse_Record (Line, Open_At + 1, Is_Node => False);
               else
                  raise Input_Error with "unknown VCG record";
               end if;
            end;
         end loop;
      exception
         when E : Input_Error =>
            Close (File);
            raise Input_Error with Path & ":" & Img (Line_Number) & ": "
              & Ada.Exceptions.Exception_Message (E);
      end;
      Close (File);
      if not Saw_Graph then
         raise Input_Error with Path
           & ": no 'graph:' header, this is not a GCC callgraph-info file";
      end if;
      Files_Loaded := Files_Loaded + 1;
   end Load_File;

   procedure Collect_Files (Path : String; Into : in out String_Vectors.Vector;
                            Level : Natural := 0)
   is
      use Ada.Directories;
   begin
      if not Exists (Path) then
         raise Input_Error with "no such file or directory: " & Path;
      end if;
      if Kind (Path) = Ordinary_File then
         Into.Append (Path);
         return;
      end if;
      if Kind (Path) /= Directory then
         return;
      end if;
      if Level > Max_Directory_Depth then
         raise Input_Error with "directory nesting too deep under " & Path
           & " (symbolic link loop?)";
      end if;
      declare
         Search : Search_Type;
         Item   : Directory_Entry_Type;
      begin
         Start_Search (Search, Path, "");
         while More_Entries (Search) loop
            Get_Next_Entry (Search, Item);
            declare
               Name : constant String := Simple_Name (Item);
            begin
               if Name = "." or else Name = ".." then
                  null;
               elsif Kind (Item) = Directory then
                  Collect_Files (Full_Name (Item), Into, Level + 1);
               elsif Kind (Item) = Ordinary_File
                 and then Name'Length > 3
                 and then Name (Name'Last - 2 .. Name'Last) = ".ci"
               then
                  Into.Append (Full_Name (Item));
               end if;
            end;
         end loop;
         End_Search (Search);
      end;
   end Collect_Files;

   procedure Build_Display_Index is
   begin
      for I in Nodes.First_Index .. Nodes.Last_Index loop
         declare
            Name     : constant String := Str (Nodes (I).Display);
            Position : constant Index_Maps.Cursor := Display_Index.Find (Name);
         begin
            if not Index_Maps.Has_Element (Position) then
               Display_Index.Insert (Name, I);
            elsif Index_Maps.Element (Position) /= I then
               Display_Index.Replace_Element (Position, Ambiguous);
            end if;
         end;
         --  Weak and file scoped definitions get a "file:name" title, so a
         --  call from another file shows up as an undefined "name". Keep
         --  the candidates to suggest a bind line for them.
         if Nodes (I).Kind = Defined and then Nodes (I).Display /= Nodes (I).Title
         then
            declare
               Name     : constant String := Str (Nodes (I).Display);
               Position : constant Index_Maps.Cursor :=
                 Scoped_Index.Find (Name);
            begin
               if not Index_Maps.Has_Element (Position) then
                  Scoped_Index.Insert (Name, I);
               else
                  Scoped_Index.Replace_Element (Position, Ambiguous);
               end if;
            end;
         end if;
      end loop;
   end Build_Display_Index;

   --  A policy name is a graph title (the linker level identity, such as
   --  "main", "uart.c:flush" or a mangled C++ name) or, failing that, the
   --  readable name GCC prints, provided only one function carries it.
   function Find_Node (Name : String) return Natural is
      Position : Index_Maps.Cursor := Title_Index.Find (Name);
   begin
      if Index_Maps.Has_Element (Position) then
         return Index_Maps.Element (Position);
      end if;
      Position := Display_Index.Find (Name);
      if not Index_Maps.Has_Element (Position) then
         return 0;
      end if;
      if Index_Maps.Element (Position) = Ambiguous then
         declare
            Candidates : Unbounded_String;
         begin
            for N of Nodes loop
               if N.Display = Name then
                  Append (Candidates, " " & Str (N.Title));
               end if;
            end loop;
            raise Input_Error with "'" & Name
              & "' names several functions, use one of:" & Str (Candidates);
         end;
      end if;
      return Index_Maps.Element (Position);
   end Find_Node;

   ---------------------------------------------------------------------
   --  Policy file
   ---------------------------------------------------------------------

   function Tokenize (Line : String) return String_Vectors.Vector is
      Result  : String_Vectors.Vector;
      Pos     : Natural := Line'First;
      Current : Unbounded_String;
   begin
      while Pos <= Line'Last loop
         if Line (Pos) = ' ' or else Line (Pos) = Ada.Characters.Latin_1.HT
           or else Line (Pos) = Ada.Characters.Latin_1.CR
         then
            Pos := Pos + 1;
         elsif Line (Pos) = '#' then
            exit;
         elsif Line (Pos) = '"' then
            Current := Null_Unbounded_String;
            Pos := Pos + 1;
            loop
               if Pos > Line'Last then
                  raise Input_Error with "unterminated quote";
               end if;
               exit when Line (Pos) = '"';
               Append (Current, Line (Pos));
               Pos := Pos + 1;
            end loop;
            Pos := Pos + 1;
            Result.Append (Str (Current));
         else
            Current := Null_Unbounded_String;
            while Pos <= Line'Last
              and then Line (Pos) /= ' '
              and then Line (Pos) /= Ada.Characters.Latin_1.HT
              and then Line (Pos) /= Ada.Characters.Latin_1.CR
            loop
               Append (Current, Line (Pos));
               Pos := Pos + 1;
            end loop;
            Result.Append (Str (Current));
         end if;
         if Result.Length > Max_Policy_Tokens then
            raise Input_Error with "too many words on one line";
         end if;
      end loop;
      return Result;
   end Tokenize;

   procedure Add_Entry_Rule (Spec : String; Origin : String; Line : Natural;
                             Budget : String := "")
   is
      Rule : Rule_Rec;
   begin
      Rule.Kind := Entry_Rule;
      Rule.Name := U (Spec);
      Rule.Origin := U (Origin);
      Rule.Line := Line;
      if Budget'Length > 0 then
         Rule.Value := Parse_Amount (Budget, "budget of " & Spec);
         Rule.Has_Value := True;
      end if;
      Rules.Append (Rule);
   end Add_Entry_Rule;

   procedure Load_Policy (Path : String) is
      File        : File_Type;
      Line_Number : Natural := 0;

      procedure Need (Words : String_Vectors.Vector; Low, High : Natural;
                      Shape : String) is
      begin
         if Natural (Words.Length) < Low or else Natural (Words.Length) > High
         then
            raise Input_Error with "expected: " & Shape;
         end if;
      end Need;

      procedure Parse_Line (Words : String_Vectors.Vector) is
         Verb : constant String :=
           Ada.Characters.Handling.To_Lower (Words (1));
         Rule : Rule_Rec;
      begin
         Rule.Origin := U (Path);
         Rule.Line := Line_Number;
         if Verb = "entry" then
            Need (Words, 2, 3, "entry NAME [BUDGET]");
            Add_Entry_Rule
              (Words (2), Path, Line_Number,
               (if Words.Length = 3 then Words (3) else ""));
         elsif Verb = "isr" then
            Need (Words, 3, 3, "isr NAME LEVEL");
            Rule.Kind := Isr_Rule;
            Rule.Name := U (Words (2));
            Rule.Value := Parse_Amount (Words (3), "interrupt level");
            Rules.Append (Rule);
         elsif Verb = "extern" then
            Need (Words, 3, 3, "extern PATTERN BYTES");
            Rule.Kind := Extern_Rule;
            Rule.Name := U (Words (2));
            Rule.Value := Parse_Amount (Words (3), "extern depth");
            Rules.Append (Rule);
         elsif Verb = "extern-default" then
            Need (Words, 2, 2, "extern-default BYTES");
            Extern_Default := Parse_Amount (Words (2), "extern-default");
            Has_Extern_Default := True;
         elsif Verb = "cut" then
            Need (Words, 2, 2, "cut PATTERN");
            Rule.Kind := Cut_Rule;
            Rule.Name := U (Words (2));
            Rules.Append (Rule);
         elsif Verb = "indirect" then
            Need (Words, 3, Max_Policy_Tokens, "indirect CALLER TARGET...");
            Rule.Kind := Indirect_Rule;
            Rule.Name := U (Words (2));
            for I in 3 .. Words.Last_Index loop
               Rule.Extra.Append (Words (I));
            end loop;
            Rules.Append (Rule);
         elsif Verb = "recursion" then
            Need (Words, 3, 3, "recursion NAME MAX_ACTIVATIONS");
            Rule.Kind := Recursion_Rule;
            Rule.Name := U (Words (2));
            Rule.Value := Parse_Amount (Words (3), "recursion bound");
            if Rule.Value < 1 or else Rule.Value > Max_Recursion_Bound then
               raise Input_Error with "recursion bound must be 1 .."
                 & Integer'Image (Max_Recursion_Bound);
            end if;
            Rules.Append (Rule);
         elsif Verb = "dynamic" then
            Need (Words, 3, 3, "dynamic NAME BYTES");
            Rule.Kind := Dynamic_Rule;
            Rule.Name := U (Words (2));
            Rule.Value := Parse_Amount (Words (3), "dynamic bound");
            Rules.Append (Rule);
         elsif Verb = "bind" then
            Need (Words, 3, 3, "bind NAME DEFINITION");
            Rule.Kind := Bind_Rule;
            Rule.Name := U (Words (2));
            Rule.Extra.Append (Words (3));
            Rules.Append (Rule);
         elsif Verb = "call-overhead" then
            Need (Words, 2, 2, "call-overhead BYTES");
            Call_Overhead := Parse_Amount (Words (2), "call-overhead");
         elsif Verb = "exception-frame" then
            Need (Words, 2, 2, "exception-frame BYTES");
            Exception_Frame := Parse_Amount (Words (2), "exception-frame");
         elsif Verb = "context-save" then
            Need (Words, 2, 2, "context-save BYTES");
            Context_Save := Parse_Amount (Words (2), "context-save");
         elsif Verb = "margin" then
            Need (Words, 2, 2, "margin PERCENT");
            Margin_Percent := Parse_Amount (Words (2), "margin");
            if Margin_Percent > 1_000 then
               raise Input_Error with "margin above 1000 percent";
            end if;
         elsif Verb = "interrupt-stack" then
            Need (Words, 2, 3, "interrupt-stack shared | separate [BUDGET]");
            declare
               Kind : constant String :=
                 Ada.Characters.Handling.To_Lower (Words (2));
            begin
               if Kind = "shared" and then Words.Length = 2 then
                  Mode := Shared_Stack;
               elsif Kind = "separate" then
                  Mode := Own_Stack;
                  if Words.Length = 3 then
                     Interrupt_Budget :=
                       Parse_Amount (Words (3), "interrupt stack budget");
                     Has_Int_Budget := True;
                  end if;
               else
                  raise Input_Error with
                    "expected: interrupt-stack shared | separate [BUDGET]";
               end if;
            end;
         else
            raise Input_Error with "unknown directive '" & Words (1) & "'";
         end if;
      end Parse_Line;

   begin
      begin
         Open (File, In_File, Path);
      exception
         when others =>
            raise Input_Error with "cannot open policy " & Path;
      end;
      begin
         while not End_Of_File (File) loop
            Line_Number := Line_Number + 1;
            declare
               Words : constant String_Vectors.Vector :=
                 Tokenize (Get_Line (File));
            begin
               if not Words.Is_Empty then
                  Parse_Line (Words);
               end if;
            end;
         end loop;
      exception
         when E : Input_Error =>
            Close (File);
            raise Input_Error with Path & ":" & Img (Line_Number) & ": "
              & Ada.Exceptions.Exception_Message (E);
      end;
      Close (File);
   end Load_Policy;

   function Where (Rule : Rule_Rec) return String is
     (if Rule.Line = 0 then Str (Rule.Origin)
      else Str (Rule.Origin) & ":" & Img (Rule.Line));

   function Resolve (Rule : Rule_Rec; Name : String) return Positive is
      Index : Natural;
   begin
      begin
         Index := Find_Node (Name);
      exception
         when E : Input_Error =>
            raise Input_Error with Where (Rule) & ": "
              & Ada.Exceptions.Exception_Message (E);
      end;
      if Index = 0 then
         raise Input_Error with Where (Rule) & ": function '" & Name
           & "' is not in the call graph";
      end if;
      return Index;
   end Resolve;

   function Matches (Pattern : String; N : Node_Rec) return Boolean is
     (Glob (Pattern, Str (N.Title)) or else Glob (Pattern, Str (N.Display)));

   procedure Apply_Extern_Rules (Wildcards : Boolean) is
   begin
      for Position in Rules.First_Index .. Rules.Last_Index loop
         declare
            R       : Rule_Rec renames Rules (Position);
            Pattern : constant String := Str (R.Name);
         begin
            if R.Kind = Extern_Rule and then Has_Wildcard (Pattern) = Wildcards
            then
               for I in Nodes.First_Index .. Nodes.Last_Index loop
                  if Nodes (I).Kind = External
                    and then not Nodes (I).Has_Assumed
                    and then Matches (Pattern, Nodes (I))
                  then
                     Nodes (I).Assumed := R.Value;
                     Nodes (I).Has_Assumed := True;
                     R.Used := R.Used + 1;
                  end if;
               end loop;
            end if;
         end;
      end loop;
   end Apply_Extern_Rules;

   --  Rewrites the graph with everything the policy asserts. Order matters:
   --  binds and indirect targets add edges, cuts remove them, then the
   --  per node assumptions are attached.
   procedure Apply_Policy is
   begin
      for R of Rules loop
         if R.Kind = Bind_Rule then
            declare
               From : constant Positive := Resolve (R, Str (R.Name));
               To   : constant Positive := Resolve (R, R.Extra (1));
            begin
               if Nodes (From).Kind /= External then
                  raise Input_Error with Where (R) & ": '" & Str (R.Name)
                    & "' already has a definition, bind is only for"
                    & " undefined references";
               end if;
               if Nodes (To).Kind /= Defined then
                  raise Input_Error with Where (R) & ": '" & R.Extra (1)
                    & "' is not a defined function";
               end if;
               Nodes (From).Kind := Defined;
               Nodes (From).Is_Thunk := True;
               Nodes (From).Frame := 0;
               Nodes (From).Frame_Known := True;
               Add_Edge (From, To, "bind at " & Where (R));
               R.Used := 1;
            end;
         end if;
      end loop;

      for R of Rules loop
         if R.Kind = Indirect_Rule then
            declare
               Caller  : constant Positive := Resolve (R, Str (R.Name));
               Kept    : Edge_Vectors.Vector;
               Removed : Boolean := False;
            begin
               for E of Nodes (Caller).Edges loop
                  if Nodes (E.Target).Kind = Placeholder then
                     Removed := True;
                  else
                     Kept.Append (E);
                  end if;
               end loop;
               Nodes (Caller).Edges := Kept;
               if not Removed then
                  Warn (Where (R) & ": '" & Str (R.Name)
                        & "' makes no indirect call any more, the listed"
                        & " targets were added anyway");
               end if;
               for Target of R.Extra loop
                  Add_Edge (Caller, Resolve (R, Target),
                            "indirect at " & Where (R));
               end loop;
               R.Used := 1;
            end;
         end if;
      end loop;

      for R of Rules loop
         if R.Kind = Cut_Rule then
            for I in Nodes.First_Index .. Nodes.Last_Index loop
               declare
                  Kept : Edge_Vectors.Vector;
                  Hit  : Boolean := False;
               begin
                  for E of Nodes (I).Edges loop
                     if Nodes (E.Target).Kind /= Placeholder
                       and then Matches (Str (R.Name), Nodes (E.Target))
                     then
                        Hit := True;
                        R.Used := R.Used + 1;
                     else
                        Kept.Append (E);
                     end if;
                  end loop;
                  if Hit then
                     Nodes (I).Edges := Kept;
                  end if;
               end;
            end loop;
            if R.Used = 0 then
               Warn (Where (R) & ": cut '" & Str (R.Name)
                     & "' matches no call, the rule is stale");
            end if;
         end if;
      end loop;

      --  Exact extern rules win over wildcard rules; among wildcard rules
      --  the first one in the file wins.
      Apply_Extern_Rules (Wildcards => False);
      Apply_Extern_Rules (Wildcards => True);
      for R of Rules loop
         if R.Kind = Extern_Rule and then R.Used = 0 then
            Warn (Where (R) & ": extern '" & Str (R.Name)
                  & "' matches no undefined function (measured frames are"
                  & " never overridden), the rule is stale");
         end if;
      end loop;
      if Has_Extern_Default then
         for I in Nodes.First_Index .. Nodes.Last_Index loop
            if Nodes (I).Kind = External and then not Nodes (I).Has_Assumed
            then
               Nodes (I).Assumed := Extern_Default;
               Nodes (I).Has_Assumed := True;
            end if;
         end loop;
      end if;

      for R of Rules loop
         if R.Kind = Dynamic_Rule then
            declare
               Index : constant Positive := Resolve (R, Str (R.Name));
            begin
               if Nodes (Index).Kind /= Defined then
                  raise Input_Error with Where (R) & ": '" & Str (R.Name)
                    & "' has no definition, use extern for it";
               end if;
               if Nodes (Index).Class /= Dynamic then
                  Warn (Where (R) & ": '" & Str (R.Name)
                        & "' no longer has a dynamic frame, the "
                        & Img (R.Value) & " bytes were added anyway");
               end if;
               Nodes (Index).Frame := Add (Nodes (Index).Frame, R.Value);
               Nodes (Index).Dyn_Bounded := True;
               R.Used := 1;
            end;
         elsif R.Kind = Recursion_Rule then
            declare
               Index : constant Positive := Resolve (R, Str (R.Name));
            begin
               Nodes (Index).Rec_Bound := Natural (R.Value);
               Nodes (Index).Rec_Line := R.Line;
               R.Used := 1;
            end;
         end if;
      end loop;

      Edge_Total := 0;
      for I in Nodes.First_Index .. Nodes.Last_Index loop
         for E of Nodes (I).Edges loop
            Edge_Total := Edge_Total + 1;
            if E.Target /= I then
               Nodes (E.Target).Callers := Nodes (E.Target).Callers + 1;
            end if;
         end loop;
      end loop;
   end Apply_Policy;

   ---------------------------------------------------------------------
   --  Analysis state
   ---------------------------------------------------------------------

   type Amount_Array is array (Positive range <>) of Amount;
   type Natural_Array is array (Positive range <>) of Natural;
   type Boolean_Array is array (Positive range <>) of Boolean;
   type Amount_Access is access Amount_Array;
   type Natural_Access is access Natural_Array;
   type Boolean_Access is access Boolean_Array;
   procedure Free is new Ada.Unchecked_Deallocation
     (Boolean_Array, Boolean_Access);
   procedure Free is new Ada.Unchecked_Deallocation
     (Natural_Array, Natural_Access);
   procedure Free is new Ada.Unchecked_Deallocation
     (Amount_Array, Amount_Access);

   type Cluster_Rec is record
      Members     : Int_Vectors.Vector;
      Is_Bounded  : Boolean := False;
      Total       : Amount := 0;
      Self_Bytes  : Amount := 0;
      Exit_Target : Natural := 0;
      Activations : Amount := 0;
   end record;

   package Cluster_Vectors is new Ada.Containers.Vectors
     (Positive, Cluster_Rec);

   Depth      : Amount_Access;
   Next_Hop   : Natural_Access;
   Scc_Of     : Natural_Access;
   Cluster_Of : Natural_Access;
   Local      : Natural_Access;
   Covered    : Boolean_Access;
   Clusters   : Cluster_Vectors.Vector;

   --  Bytes a function itself puts on the stack. Unknown figures count as
   --  zero here and are reported as proof gaps by the reachability pass.
   function Own (Index : Positive) return Amount is
      N : Node_Rec renames Nodes (Index);
   begin
      case N.Kind is
         when Defined =>
            return (if N.Is_Thunk then 0 else Add (N.Frame, Call_Overhead));
         when External =>
            return (if N.Has_Assumed then N.Assumed else 0);
         when Placeholder =>
            return 0;
      end case;
   end Own;

   --  Bound for one strongly connected component that contains a cycle.
   --
   --  B is the set of members carrying a `recursion` bound. If the members
   --  outside B still form a cycle, nothing limits the recursion and the
   --  component is a proof gap. Otherwise any call chain inside the
   --  component is a walk that visits B at most N = sum of the bounds
   --  times, and those visits cut it into at most N + 1 stretches, each a
   --  simple path in the acyclic remainder. With L the heaviest such path
   --  and T the heaviest final stretch plus whatever it calls outside the
   --  component, the chain can never exceed
   --
   --     sum over B of bound * frame  +  N * L  +  T.
   procedure Solve_Cluster (Component : Positive;
                            Members   : Int_Vectors.Vector)
   is
      Count : constant Natural := Natural (Members.Length);

      --  Heap, not stack: a component can hold a large share of the image.
      Exit_Depth_Store  : Amount_Access := new Amount_Array'(1 .. Count => 0);
      Exit_Target_Store : Natural_Access :=
        new Natural_Array'(1 .. Count => 0);
      In_Degree_Store   : Natural_Access :=
        new Natural_Array'(1 .. Count => 0);
      Order_Store       : Natural_Access :=
        new Natural_Array'(1 .. Count => 0);
      Path_Len_Store    : Amount_Access := new Amount_Array'(1 .. Count => 0);
      Best_Store        : Amount_Access := new Amount_Array'(1 .. Count => 0);
      Best_Target_Store : Natural_Access :=
        new Natural_Array'(1 .. Count => 0);

      Exit_Depth  : Amount_Array renames Exit_Depth_Store.all;
      Exit_Target : Natural_Array renames Exit_Target_Store.all;
      In_Degree   : Natural_Array renames In_Degree_Store.all;
      Order       : Natural_Array renames Order_Store.all;
      Path_Len    : Amount_Array renames Path_Len_Store.all;
      Best        : Amount_Array renames Best_Store.all;
      Best_Target : Natural_Array renames Best_Target_Store.all;

      Order_Len   : Natural := 0;
      Free_Count  : Natural := 0;
      Head        : Natural := 1;
      Cluster     : Cluster_Rec;

      function Is_Bound (I : Positive) return Boolean is
        (Nodes (Members (I)).Rec_Bound > 0);
   begin
      Cluster.Members := Members;
      for I in 1 .. Count loop
         Local (Members (I)) := I;
      end loop;

      for I in 1 .. Count loop
         if not Is_Bound (I) then
            Free_Count := Free_Count + 1;
         end if;
         for E of Nodes (Members (I)).Edges loop
            if Scc_Of (E.Target) /= Component then
               if Exit_Target (I) = 0 or else Depth (E.Target) > Exit_Depth (I)
               then
                  Exit_Depth (I) := Depth (E.Target);
                  Exit_Target (I) := E.Target;
               end if;
            elsif not Is_Bound (I) and then not Is_Bound (Local (E.Target))
            then
               In_Degree (Local (E.Target)) := In_Degree (Local (E.Target)) + 1;
            end if;
         end loop;
      end loop;

      for I in 1 .. Count loop
         if not Is_Bound (I) and then In_Degree (I) = 0 then
            Order_Len := Order_Len + 1;
            Order (Order_Len) := I;
         end if;
      end loop;
      while Head <= Order_Len loop
         for E of Nodes (Members (Order (Head))).Edges loop
            if Scc_Of (E.Target) = Component
              and then not Is_Bound (Local (E.Target))
            then
               In_Degree (Local (E.Target)) := In_Degree (Local (E.Target)) - 1;
               if In_Degree (Local (E.Target)) = 0 then
                  Order_Len := Order_Len + 1;
                  Order (Order_Len) := Local (E.Target);
               end if;
            end if;
         end loop;
         Head := Head + 1;
      end loop;

      if Order_Len < Free_Count then
         --  A cycle survives. Report the best lower bound we have: one
         --  activation of the heaviest member plus what it calls outside.
         Cluster.Is_Bounded := False;
         for I in 1 .. Count loop
            declare
               Candidate : constant Amount :=
                 Add (Own (Members (I)), Exit_Depth (I));
            begin
               if Candidate >= Cluster.Total then
                  Cluster.Total := Candidate;
                  Cluster.Self_Bytes := Own (Members (I));
                  Cluster.Exit_Target := Exit_Target (I);
               end if;
            end;
         end loop;
      else
         declare
            Sum_Bound   : Amount := 0;
            Activations : Amount := 0;
            Longest     : Amount := 0;
            Tail        : Amount := 0;
            Tail_Target : Natural := 0;
         begin
            for K in reverse 1 .. Order_Len loop
               declare
                  I        : constant Positive := Order (K);
                  Below    : Amount := 0;
                  Finish   : Amount := Exit_Depth (I);
                  Finish_T : Natural := Exit_Target (I);
               begin
                  for E of Nodes (Members (I)).Edges loop
                     if Scc_Of (E.Target) = Component
                       and then not Is_Bound (Local (E.Target))
                     then
                        Below := Amount'Max
                          (Below, Path_Len (Local (E.Target)));
                        if Best (Local (E.Target)) > Finish then
                           Finish := Best (Local (E.Target));
                           Finish_T := Best_Target (Local (E.Target));
                        end if;
                     end if;
                  end loop;
                  Path_Len (I) := Add (Own (Members (I)), Below);
                  Best (I) := Add (Own (Members (I)), Finish);
                  Best_Target (I) := Finish_T;
                  Longest := Amount'Max (Longest, Path_Len (I));
                  if Best (I) > Tail or else Tail_Target = 0 then
                     Tail := Best (I);
                     Tail_Target := Finish_T;
                  end if;
               end;
            end loop;
            for I in 1 .. Count loop
               if Is_Bound (I) then
                  declare
                     Bound : constant Amount :=
                       Amount (Nodes (Members (I)).Rec_Bound);
                  begin
                     Sum_Bound := Add (Sum_Bound,
                                       Mul (Bound, Own (Members (I))));
                     Activations := Add (Activations, Bound);
                     if Exit_Depth (I) > Tail
                       or else (Tail_Target = 0 and then Exit_Target (I) /= 0
                                and then Exit_Depth (I) >= Tail)
                     then
                        Tail := Exit_Depth (I);
                        Tail_Target := Exit_Target (I);
                     end if;
                  end;
               end if;
            end loop;
            Cluster.Is_Bounded := True;
            Cluster.Activations := Activations;
            Cluster.Total :=
              Add (Add (Sum_Bound, Mul (Activations, Longest)), Tail);
            Cluster.Exit_Target := Tail_Target;
            Cluster.Self_Bytes :=
              (if Tail_Target = 0 then Cluster.Total
               elsif Cluster.Total >= Depth_Limit then Depth_Limit
               else Cluster.Total - Depth (Tail_Target));
         end;
      end if;

      Clusters.Append (Cluster);
      for I in 1 .. Count loop
         Depth (Members (I)) := Cluster.Total;
         Next_Hop (Members (I)) := Cluster.Exit_Target;
         Cluster_Of (Members (I)) := Clusters.Last_Index;
      end loop;

      Free (Exit_Depth_Store);
      Free (Exit_Target_Store);
      Free (In_Degree_Store);
      Free (Order_Store);
      Free (Path_Len_Store);
      Free (Best_Store);
      Free (Best_Target_Store);
   end Solve_Cluster;

   --  Tarjan's algorithm with an explicit work stack. A stack analyser
   --  that recursed once per function of a deep call graph would be a poor
   --  joke. Components come out callees first, which is exactly the order
   --  the depth computation needs.
   procedure Compute_Depths is
      Count : constant Natural := Natural (Nodes.Length);

      Number_Store   : Natural_Access := new Natural_Array'(1 .. Count => 0);
      Low_Store      : Natural_Access := new Natural_Array'(1 .. Count => 0);
      Cursor_Store   : Natural_Access := new Natural_Array'(1 .. Count => 0);
      Work_Store     : Natural_Access := new Natural_Array'(1 .. Count => 0);
      Stack_Store    : Natural_Access := new Natural_Array'(1 .. Count => 0);
      On_Stack_Store : Boolean_Access :=
        new Boolean_Array'(1 .. Count => False);

      Number   : Natural_Array renames Number_Store.all;
      Low      : Natural_Array renames Low_Store.all;
      Cursor   : Natural_Array renames Cursor_Store.all;
      Work     : Natural_Array renames Work_Store.all;
      Stack    : Natural_Array renames Stack_Store.all;
      On_Stack : Boolean_Array renames On_Stack_Store.all;
      Work_Top  : Natural := 0;
      Stack_Top : Natural := 0;
      Counter   : Natural := 0;
      Component : Natural := 0;

      procedure Close_Component (Root : Positive) is
         Members   : Int_Vectors.Vector;
         Top       : Positive;
         Self_Loop : Boolean := False;
      begin
         Component := Component + 1;
         loop
            Top := Stack (Stack_Top);
            Stack_Top := Stack_Top - 1;
            On_Stack (Top) := False;
            Scc_Of (Top) := Component;
            Members.Append (Top);
            exit when Top = Root;
         end loop;
         if Members.Length = 1 then
            for E of Nodes (Root).Edges loop
               if E.Target = Root then
                  Self_Loop := True;
               end if;
            end loop;
         end if;
         if Members.Length > 1 or else Self_Loop then
            Int_Sorting.Sort (Members);
            Solve_Cluster (Component, Members);
         else
            declare
               Deepest : Amount := 0;
               Via     : Natural := 0;
            begin
               for E of Nodes (Root).Edges loop
                  if Via = 0 or else Depth (E.Target) > Deepest then
                     Deepest := Depth (E.Target);
                     Via := E.Target;
                  end if;
               end loop;
               Depth (Root) := Add (Own (Root), Deepest);
               Next_Hop (Root) := Via;
            end;
         end if;
      end Close_Component;

   begin
      for Start in 1 .. Count loop
         if Number (Start) = 0 then
            Counter := Counter + 1;
            Number (Start) := Counter;
            Low (Start) := Counter;
            Work_Top := 1;
            Work (1) := Start;
            Stack_Top := Stack_Top + 1;
            Stack (Stack_Top) := Start;
            On_Stack (Start) := True;

            while Work_Top > 0 loop
               declare
                  V : constant Positive := Work (Work_Top);
               begin
                  if Cursor (V) < Natural (Nodes (V).Edges.Length) then
                     Cursor (V) := Cursor (V) + 1;
                     declare
                        W : constant Positive :=
                          Nodes (V).Edges (Cursor (V)).Target;
                     begin
                        if Number (W) = 0 then
                           Counter := Counter + 1;
                           Number (W) := Counter;
                           Low (W) := Counter;
                           Work_Top := Work_Top + 1;
                           Work (Work_Top) := W;
                           Stack_Top := Stack_Top + 1;
                           Stack (Stack_Top) := W;
                           On_Stack (W) := True;
                        elsif On_Stack (W) then
                           Low (V) := Natural'Min (Low (V), Number (W));
                        end if;
                     end;
                  else
                     if Low (V) = Number (V) then
                        Close_Component (V);
                     end if;
                     Work_Top := Work_Top - 1;
                     if Work_Top > 0 then
                        Low (Work (Work_Top)) :=
                          Natural'Min (Low (Work (Work_Top)), Low (V));
                     end if;
                  end if;
               end;
            end loop;
         end if;
      end loop;

      for I in Nodes.First_Index .. Nodes.Last_Index loop
         if Nodes (I).Rec_Bound > 0 and then Cluster_Of (I) = 0 then
            Warn (Str (Policy_Path) & ":" & Img (Nodes (I).Rec_Line)
                  & ": '" & Str (Nodes (I).Display)
                  & "' is not part of any recursion, the rule is stale");
         end if;
      end loop;

      Free (Number_Store);
      Free (Low_Store);
      Free (Cursor_Store);
      Free (Work_Store);
      Free (Stack_Store);
      Free (On_Stack_Store);
   end Compute_Depths;

   ---------------------------------------------------------------------
   --  Proof gaps and stacks
   ---------------------------------------------------------------------

   type Gap_Kind is
     (Unresolved_Extern, Indirect_Call, Unbounded_Dynamic,
      Unbounded_Recursion, Missing_Frame);

   type Gap_Rec is record
      Kind    : Gap_Kind := Missing_Frame;
      Subject : Unbounded_String;
      Site    : Unbounded_String;
      Fix     : Unbounded_String;
   end record;

   package Gap_Vectors is new Ada.Containers.Vectors (Positive, Gap_Rec);

   function Gap_Label (Kind : Gap_Kind) return String is
     (case Kind is
         when Unresolved_Extern   => "undefined function",
         when Indirect_Call       => "indirect call",
         when Unbounded_Dynamic   => "dynamic frame",
         when Unbounded_Recursion => "unbounded recursion",
         when Missing_Frame       => "no stack figure");

   function Gap_Slug (Kind : Gap_Kind) return String is
     (case Kind is
         when Unresolved_Extern   => "undefined_function",
         when Indirect_Call       => "indirect_call",
         when Unbounded_Dynamic   => "dynamic_frame",
         when Unbounded_Recursion => "unbounded_recursion",
         when Missing_Frame       => "missing_frame");

   function Quote_Name (Name : String) return String is
     (if (for some C of Name => C = ' ' or else C = '#')
      then """" & Name & """" else Name);

   function Policy_Name (Index : Positive) return String is
      Display  : constant String := Str (Nodes (Index).Display);
      Position : constant Index_Maps.Cursor := Display_Index.Find (Display);
   begin
      if Index_Maps.Has_Element (Position)
        and then Index_Maps.Element (Position) = Index
        and then not Title_Index.Contains (Display)
        and then (for all C of Display => C /= '"')
      then
         return Quote_Name (Display);
      end if;
      return Quote_Name (Str (Nodes (Index).Title));
   end Policy_Name;

   function Cluster_Names (Cluster : Cluster_Rec) return String is
      Result : Unbounded_String;
      Shown  : Natural := 0;
   begin
      for M of Cluster.Members loop
         exit when Shown = Max_Cluster_Names;
         if Shown > 0 then
            Append (Result, ", ");
         end if;
         Append (Result, Str (Nodes (M).Display));
         Shown := Shown + 1;
      end loop;
      if Natural (Cluster.Members.Length) > Shown then
         Append (Result, " and"
                 & Natural'Image (Natural (Cluster.Members.Length) - Shown)
                 & " more");
      end if;
      return Str (Result);
   end Cluster_Names;

   --  Walks everything reachable from Root and records each place where
   --  the bound rests on a figure nobody supplied.
   procedure Collect_Gaps (Root : Positive; Gaps : out Gap_Vectors.Vector;
                           Reached : out Natural)
   is
      Count   : constant Natural := Natural (Nodes.Length);
      Seen    : Boolean_Access := new Boolean_Array'(1 .. Count => False);
      Cluster_Seen : Boolean_Access :=
        new Boolean_Array'(1 .. Natural (Clusters.Length) + 1 => False);
      Pending : Int_Vectors.Vector;

      procedure Visit (Index : Positive; Caller : Natural; Site : String) is
         N : Node_Rec renames Nodes (Index);
      begin
         if N.Kind = Placeholder then
            --  One gap per calling function, so every caller is listed.
            Gaps.Append
              (Gap_Rec'(Kind    => Indirect_Call,
                Subject => Nodes (Caller).Display,
                Site    => U (Site),
                Fix     => U ("indirect " & Policy_Name (Caller)
                              & " TARGET...")));
            return;
         end if;
         if Seen (Index) then
            return;
         end if;
         Seen (Index) := True;
         Covered (Index) := True;
         Reached := Reached + 1;
         Pending.Append (Index);

         if N.Kind = External then
            if not N.Has_Assumed then
               declare
                  Hint     : Unbounded_String :=
                    U ("extern " & Policy_Name (Index) & " BYTES");
                  Position : constant Index_Maps.Cursor :=
                    Scoped_Index.Find (Str (N.Title));
               begin
                  if Index_Maps.Has_Element (Position) then
                     if Index_Maps.Element (Position) = Ambiguous then
                        Append (Hint, "  (or bind it: several file scoped"
                                & " or weak definitions carry this name)");
                     else
                        Append
                          (Hint, "  (or: bind " & Policy_Name (Index) & " "
                           & Quote_Name
                             (Str (Nodes (Index_Maps.Element (Position)).Title))
                           & ")");
                     end if;
                  end if;
                  Gaps.Append
                    (Gap_Rec'(Kind    => Unresolved_Extern,
                      Subject => N.Display,
                      Site    => U ((if Caller = 0 then ""
                                     else "called from "
                                       & Str (Nodes (Caller).Display)
                                       & (if Site'Length > 0
                                          then " at " & Site else ""))),
                      Fix     => Hint));
               end;
            end if;
            return;
         end if;

         if not N.Frame_Known then
            Gaps.Append
              (Gap_Rec'(Kind    => Missing_Frame,
                Subject => N.Display,
                Site    => N.Location,
                Fix     => U ("compile with -fcallgraph-info=su,da")));
         elsif N.Class = Dynamic and then not N.Dyn_Bounded then
            Gaps.Append
              (Gap_Rec'(Kind    => Unbounded_Dynamic,
                Subject => N.Display,
                Site    => N.Location,
                Fix     => U ("dynamic " & Policy_Name (Index) & " BYTES")));
         end if;

         if Cluster_Of (Index) /= 0
           and then not Clusters (Cluster_Of (Index)).Is_Bounded
           and then not Cluster_Seen (Cluster_Of (Index))
         then
            Cluster_Seen (Cluster_Of (Index)) := True;
            Gaps.Append
              (Gap_Rec'(Kind    => Unbounded_Recursion,
                Subject => U (Cluster_Names (Clusters (Cluster_Of (Index)))),
                Site    => N.Location,
                Fix     => U ("recursion NAME MAX_ACTIVATIONS for enough of"
                              & " these functions to break every cycle")));
         end if;
      end Visit;

   begin
      Reached := 0;
      Gaps.Clear;
      Visit (Root, 0, "");
      while not Pending.Is_Empty loop
         declare
            Index : constant Positive := Pending.Last_Element;
         begin
            Pending.Delete_Last;
            for E of Nodes (Index).Edges loop
               Visit (E.Target, Index, Str (E.Site));
            end loop;
         end;
      end loop;
      Free (Seen);
      Free (Cluster_Seen);
   end Collect_Gaps;

   type Verdict_Kind is (Pass, Fail, Unproven, Measured);
   type Stack_Kind is (Task_Stack, Interrupt_Stack);

   type Stack_Rec is record
      Name        : Unbounded_String;
      Kind        : Stack_Kind := Task_Stack;
      Node        : Natural := 0;
      Budget      : Amount := 0;
      Has_Budget  : Boolean := False;
      Chain       : Amount := 0;
      Interrupts  : Amount := 0;
      Saved       : Amount := 0;
      Required    : Amount := 0;
      With_Margin : Amount := 0;
      Proven      : Boolean := True;
      Isr_Gaps    : Natural := 0;
      Reached     : Natural := 0;
      Verdict     : Verdict_Kind := Measured;
      Gaps        : Gap_Vectors.Vector;
   end record;

   package Stack_Vectors is new Ada.Containers.Vectors (Positive, Stack_Rec);

   type Handler_Rec is record
      Node  : Positive;
      Level : Amount;
      Bytes : Amount;
      Gaps  : Gap_Vectors.Vector;
   end record;

   package Handler_Vectors is new Ada.Containers.Vectors
     (Positive, Handler_Rec);

   type Level_Rec is record
      Bytes   : Amount := 0;
      Handler : Natural := 0;
   end record;

   package Level_Maps is new Ada.Containers.Ordered_Maps (Amount, Level_Rec);

   Stacks        : Stack_Vectors.Vector;
   Handlers      : Handler_Vectors.Vector;
   Levels        : Level_Maps.Map;
   Nest_Bytes    : Amount := 0;
   Handler_Gaps  : Natural := 0;
   Auto_Entries  : Boolean := False;
   Uncovered     : Int_Vectors.Vector;

   procedure Judge (S : in out Stack_Rec) is
   begin
      S.Required := Add (Add (S.Chain, S.Interrupts), S.Saved);
      S.With_Margin :=
        Add (S.Required, (Mul (S.Required, Margin_Percent) + 99) / 100);
      if S.Has_Budget and then S.With_Margin > S.Budget then
         S.Verdict := Fail;
      elsif not S.Proven then
         S.Verdict := Unproven;
      elsif S.Has_Budget then
         S.Verdict := Pass;
      else
         S.Verdict := Measured;
      end if;
   end Judge;

   procedure Evaluate is
      Any_Entry : Boolean := False;
   begin
      --  Interrupt handlers first: tasks need the nesting total.
      for R of Rules loop
         if R.Kind = Isr_Rule then
            declare
               H       : Handler_Rec :=
                 (Node  => Resolve (R, Str (R.Name)),
                  Level => R.Value,
                  Bytes => 0,
                  Gaps  => Gap_Vectors.Empty_Vector);
               Reached : Natural;
            begin
               H.Bytes := Add (Depth (H.Node), Exception_Frame);
               Collect_Gaps (H.Node, H.Gaps, Reached);
               Handler_Gaps := Handler_Gaps + Natural (H.Gaps.Length);
               Handlers.Append (H);
               if not Levels.Contains (H.Level)
                 or else Levels (H.Level).Bytes < H.Bytes
               then
                  Levels.Include
                    (H.Level, (Bytes => H.Bytes,
                               Handler => Handlers.Last_Index));
               end if;
            end;
         end if;
      end loop;
      --  Handlers on one preemption level cannot interrupt each other, so
      --  only the deepest of each level can be on the stack at once.
      for L of Levels loop
         Nest_Bytes := Add (Nest_Bytes, L.Bytes);
      end loop;

      for R of Rules loop
         if R.Kind = Entry_Rule then
            Any_Entry := True;
         end if;
      end loop;
      if not Any_Entry then
         --  No entry points given: measure every function nobody calls.
         Auto_Entries := True;
         for I in Nodes.First_Index .. Nodes.Last_Index loop
            if Nodes (I).Kind = Defined and then Nodes (I).Callers = 0
              and then not Nodes (I).Is_Thunk
              and then not (for some H of Handlers => H.Node = I)
            then
               Add_Entry_Rule (Str (Nodes (I).Title), "auto", 0);
            end if;
         end loop;
      end if;

      for R of Rules loop
         if R.Kind = Entry_Rule then
            declare
               S : Stack_Rec;
            begin
               S.Node := Resolve (R, Str (R.Name));
               if Nodes (S.Node).Kind /= Defined then
                  raise Input_Error with Where (R) & ": entry '"
                    & Str (R.Name) & "' has no definition in the call graph";
               end if;
               S.Name := Nodes (S.Node).Display;
               S.Budget := R.Value;
               S.Has_Budget := R.Has_Value;
               S.Chain := Depth (S.Node);
               S.Saved := Context_Save;
               Collect_Gaps (S.Node, S.Gaps, S.Reached);
               S.Proven := S.Gaps.Is_Empty;
               if not Handlers.Is_Empty then
                  if Mode = Shared_Stack then
                     S.Interrupts := Nest_Bytes;
                     S.Isr_Gaps := Handler_Gaps;
                     S.Proven := S.Proven and then Handler_Gaps = 0;
                  else
                     --  The hardware pushes one exception frame on the
                     --  interrupted task before switching stacks.
                     S.Interrupts := Exception_Frame;
                  end if;
               end if;
               Judge (S);
               Stacks.Append (S);
            end;
         end if;
      end loop;

      if Mode = Own_Stack and then not Handlers.Is_Empty then
         declare
            S : Stack_Rec;
         begin
            S.Name := U ("<interrupt stack>");
            S.Kind := Interrupt_Stack;
            S.Budget := Interrupt_Budget;
            S.Has_Budget := Has_Int_Budget;
            S.Interrupts := Nest_Bytes;
            S.Isr_Gaps := Handler_Gaps;
            S.Proven := Handler_Gaps = 0;
            Judge (S);
            Stacks.Append (S);
         end;
      elsif Mode = Own_Stack and then Has_Int_Budget then
         Warn ("interrupt-stack separate has a budget but no isr is declared");
      end if;

      for I in Nodes.First_Index .. Nodes.Last_Index loop
         if Nodes (I).Kind = Defined and then not Covered (I)
           and then Nodes (I).Callers = 0 and then not Nodes (I).Is_Thunk
         then
            Uncovered.Append (I);
         end if;
      end loop;
   end Evaluate;

   ---------------------------------------------------------------------
   --  Reports
   ---------------------------------------------------------------------

   type Chain_Step is record
      Bytes : Amount;
      Known : Boolean;
      Name  : Unbounded_String;
      Note  : Unbounded_String;
   end record;

   package Step_Vectors is new Ada.Containers.Vectors (Positive, Chain_Step);

   function Deepest_Chain (Root : Positive) return Step_Vectors.Vector is
      Steps   : Step_Vectors.Vector;
      Current : Natural := Root;
   begin
      while Current /= 0 loop
         if Cluster_Of (Current) /= 0 then
            declare
               C : Cluster_Rec renames Clusters (Cluster_Of (Current));
            begin
               Steps.Append
                 (Chain_Step'(Bytes => C.Self_Bytes,
                   Known => C.Is_Bounded,
                   Name  => U ("recursion: " & Cluster_Names (C)),
                   Note  => U ((if C.Is_Bounded
                                then "at most " & Img (C.Activations)
                                  & " bounded activations"
                                else "no bound, one activation counted"))));
               Current := C.Exit_Target;
            end;
         else
            declare
               N : Node_Rec renames Nodes (Current);
            begin
               Steps.Append
                 (Chain_Step'(Bytes => Own (Current),
                   Known => (case N.Kind is
                                when Defined =>
                                  N.Frame_Known
                                  and then (N.Class /= Dynamic
                                            or else N.Dyn_Bounded),
                                when External => N.Has_Assumed,
                                when Placeholder => False),
                   Name  => N.Display,
                   Note  => (case N.Kind is
                                when Defined => N.Location,
                                when External =>
                                  U ((if N.Has_Assumed then "assumed by policy"
                                      else "undefined, counted as 0")),
                                when Placeholder =>
                                  U ("target unknown, counted as 0"))));
               Current := Next_Hop (Current);
            end;
         end if;
      end loop;
      return Steps;
   end Deepest_Chain;

   function Verdict_Text (V : Verdict_Kind) return String is
     (case V is
         when Pass     => "PASS",
         when Fail     => "FAIL",
         when Unproven => "UNPROVEN",
         when Measured => "MEASURED");

   function Defined_Count return Natural is
      Result : Natural := 0;
   begin
      for N of Nodes loop
         if N.Kind = Defined and then not N.Is_Thunk then
            Result := Result + 1;
         end if;
      end loop;
      return Result;
   end Defined_Count;

   function External_Count return Natural is
      Result : Natural := 0;
   begin
      for N of Nodes loop
         if N.Kind = External then
            Result := Result + 1;
         end if;
      end loop;
      return Result;
   end External_Count;

   --  The largest frames on analysed stacks: where to look first when a
   --  budget fails.
   function Heaviest (Limit : Natural) return Int_Vectors.Vector is
      Result : Int_Vectors.Vector;
      Taken  : Boolean_Access :=
        new Boolean_Array'(1 .. Natural (Nodes.Length) => False);
   begin
      for Round in 1 .. Limit loop
         declare
            Pick : Natural := 0;
         begin
            for I in Nodes.First_Index .. Nodes.Last_Index loop
               if Covered (I) and then not Taken (I)
                 and then Nodes (I).Kind = Defined
                 and then Nodes (I).Frame > 0
                 and then (Pick = 0
                           or else Nodes (I).Frame > Nodes (Pick).Frame)
               then
                  Pick := I;
               end if;
            end loop;
            exit when Pick = 0;
            Taken (Pick) := True;
            Result.Append (Pick);
         end;
      end loop;
      Free (Taken);
      return Result;
   end Heaviest;

   procedure Print_Gaps (Gaps : Gap_Vectors.Vector; Indent : String) is
      Shown : Natural := 0;
   begin
      for G of Gaps loop
         exit when Shown = Max_Listed_Gaps;
         Put_Line (Indent & Pad_Right (Gap_Label (G.Kind), 21)
                   & Str (G.Subject)
                   & (if Length (G.Site) > 0 then "  [" & Str (G.Site) & "]"
                      else ""));
         Put_Line (Indent & Pad_Right ("", 21) & "fix: " & Str (G.Fix));
         Shown := Shown + 1;
      end loop;
      if Natural (Gaps.Length) > Shown then
         Put_Line (Indent & "and" & Natural'Image (Natural (Gaps.Length) - Shown)
                   & " more, use --format json for the full list");
      end if;
   end Print_Gaps;

   procedure Print_Text is
   begin
      Put_Line ("Worst Case Stack Auditor");
      Put_Line ("  graph    " & Img (Defined_Count) & " functions, "
                & Img (External_Count) & " undefined, "
                & Img (Edge_Total) & " calls, "
                & Img (Natural (Clusters.Length)) & " recursion clusters, "
                & Img (Files_Loaded) & " files");
      Put_Line ("  policy   "
                & (if Length (Policy_Path) > 0 then Str (Policy_Path)
                   else "none")
                & "  call-overhead " & Img (Call_Overhead)
                & "  exception-frame " & Img (Exception_Frame)
                & "  context-save " & Img (Context_Save)
                & "  margin " & Img (Margin_Percent) & "%");
      if Auto_Entries then
         Put_Line ("  entries  none declared, measuring every function"
                   & " that nothing calls");
      end if;
      if Divergent_Total > 0 then
         Put_Line ("  note     " & Img (Divergent_Total)
                   & " functions are defined more than once with different"
                   & " frames, the largest was used");
      end if;

      for S of Stacks loop
         New_Line;
         Put_Line ("STACK " & Pad_Right (Str (S.Name), 48) & " "
                   & Verdict_Text (S.Verdict));
         Put_Line ("  worst case   "
                   & (if S.Proven then "" else "at least ")
                   & Img (S.Required) & " bytes"
                   & (if S.Kind = Task_Stack
                      then "  (call chain " & Img (S.Chain)
                        & ", interrupts " & Img (S.Interrupts)
                        & ", context save " & Img (S.Saved) & ")"
                      else "  (deepest handler of each level, nested)"));
         if S.Has_Budget then
            Put_Line ("  budget       " & Img (S.Budget) & " bytes, need "
                      & Img (S.With_Margin) & " with margin, "
                      & (if S.With_Margin > S.Budget
                         then "over by " & Img (S.With_Margin - S.Budget)
                         else "headroom " & Img (S.Budget - S.With_Margin)));
         elsif Margin_Percent > 0 then
            Put_Line ("  budget       none, size it at "
                      & Img (S.With_Margin) & " bytes or more");
         end if;
         if not S.Proven then
            Put_Line ("  proof        incomplete: "
                      & Img (Natural (S.Gaps.Length)) & " gaps on this stack"
                      & (if S.Isr_Gaps > 0
                         then ", " & Img (S.Isr_Gaps)
                           & " in interrupt handlers" else "")
                      & ". The figure is a lower bound.");
         end if;
         if S.Kind = Task_Stack then
            Put_Line ("  deepest chain");
            for Step of Deepest_Chain (S.Node) loop
               Put_Line ("    "
                         & Pad_Left ((if Step.Known then Img (Step.Bytes)
                                      else Img (Step.Bytes) & "?"), 10)
                         & "  " & Str (Step.Name)
                         & (if Length (Step.Note) > 0
                            then "  [" & Str (Step.Note) & "]" else ""));
            end loop;
            if not S.Gaps.Is_Empty then
               Put_Line ("  gaps");
               Print_Gaps (S.Gaps, "    ");
            end if;
         end if;
      end loop;

      if not Handlers.Is_Empty then
         New_Line;
         Put_Line ("INTERRUPTS  "
                   & (if Mode = Shared_Stack then "run on the interrupted stack"
                      else "run on their own stack")
                   & ", nesting total " & Img (Nest_Bytes) & " bytes");
         for H of Handlers loop
            Put_Line ("  level " & Pad_Left (Img (H.Level), 4) & "  "
                      & Pad_Left (Img (H.Bytes), 8) & "  "
                      & Str (Nodes (H.Node).Display)
                      & (if Levels (H.Level).Handler /= 0
                           and then Handlers (Levels (H.Level).Handler).Node
                                    = H.Node
                         then "  (deepest of its level)" else ""));
            Print_Gaps (H.Gaps, "      ");
         end loop;
      end if;

      declare
         Heavy : constant Int_Vectors.Vector := Heaviest (Top_Count);
      begin
         if not Heavy.Is_Empty then
            New_Line;
            Put_Line ("LARGEST FRAMES ON ANALYSED STACKS");
            for I of Heavy loop
               Put_Line ("  " & Pad_Left (Img (Nodes (I).Frame), 10) & "  "
                         & Str (Nodes (I).Display) & "  ["
                         & Str (Nodes (I).Location) & "]");
            end loop;
         end if;
      end;

      if not Uncovered.Is_Empty then
         New_Line;
         Put_Line ("NEVER ANALYSED  " & Img (Natural (Uncovered.Length))
                   & " functions that nothing calls and no entry or isr"
                   & " covers");
         Put_Line ("  Each is dead code, a missing entry or isr line, or a"
                   & " callback reached through a pointer.");
         for K in 1 .. Natural'Min (Top_Count, Natural (Uncovered.Length))
         loop
            Put_Line ("  " & Pad_Left (Img (Depth (Uncovered (K))), 10) & "  "
                      & Str (Nodes (Uncovered (K)).Display) & "  ["
                      & Str (Nodes (Uncovered (K)).Location) & "]");
         end loop;
         if Natural (Uncovered.Length) > Top_Count then
            Put_Line ("  and"
                      & Natural'Image (Natural (Uncovered.Length) - Top_Count)
                      & " more");
         end if;
      end if;

      if not Warnings.Is_Empty then
         New_Line;
         Put_Line ("WARNINGS");
         for W of Warnings loop
            Put_Line ("  " & W);
         end loop;
      end if;
   end Print_Text;

   procedure Print_Json is
      First : Boolean;

      procedure Put_Gaps (Gaps : Gap_Vectors.Vector) is
         First_Gap : Boolean := True;
      begin
         Put ("[");
         for G of Gaps loop
            if not First_Gap then
               Put (",");
            end if;
            First_Gap := False;
            Put ("{""kind"":" & Json_Text (Gap_Slug (G.Kind))
                 & ",""subject"":" & Json_Text (Str (G.Subject))
                 & ",""site"":" & Json_Text (Str (G.Site))
                 & ",""fix"":" & Json_Text (Str (G.Fix)) & "}");
         end loop;
         Put ("]");
      end Put_Gaps;

      function Flag (Value : Boolean) return String is
        (if Value then "true" else "false");
   begin
      Put_Line ("{");
      Put_Line ("  ""tool"": ""WorstCaseStackAuditor"",");
      Put_Line ("  ""graph"": {""functions"": " & Img (Defined_Count)
                & ", ""undefined"": " & Img (External_Count)
                & ", ""calls"": " & Img (Edge_Total)
                & ", ""recursion_clusters"": "
                & Img (Natural (Clusters.Length))
                & ", ""files"": " & Img (Files_Loaded)
                & ", ""divergent_duplicates"": " & Img (Divergent_Total)
                & "},");
      Put_Line ("  ""policy"": {""file"": " & Json_Text (Str (Policy_Path))
                & ", ""call_overhead"": " & Img (Call_Overhead)
                & ", ""exception_frame"": " & Img (Exception_Frame)
                & ", ""context_save"": " & Img (Context_Save)
                & ", ""margin_percent"": " & Img (Margin_Percent)
                & ", ""interrupt_stack"": "
                & (if Mode = Shared_Stack then """shared""" else """separate""")
                & ", ""auto_entries"": " & Flag (Auto_Entries) & "},");
      Put_Line ("  ""stacks"": [");
      First := True;
      for S of Stacks loop
         if not First then
            Put_Line (",");
         end if;
         First := False;
         Put ("    {""name"": " & Json_Text (Str (S.Name))
              & ", ""kind"": "
              & (if S.Kind = Task_Stack then """task""" else """interrupt""")
              & ", ""verdict"": " & Json_Text (Verdict_Text (S.Verdict))
              & ", ""proven"": " & Flag (S.Proven)
              & ", ""budget"": "
              & (if S.Has_Budget then Img (S.Budget) else "null")
              & ", ""required"": " & Img (S.Required)
              & ", ""required_with_margin"": " & Img (S.With_Margin)
              & ", ""call_chain"": " & Img (S.Chain)
              & ", ""interrupts"": " & Img (S.Interrupts)
              & ", ""context_save"": " & Img (S.Saved)
              & ", ""functions_reached"": " & Img (S.Reached)
              & ", ""handler_gaps"": " & Img (S.Isr_Gaps)
              & ", ""chain"": [");
         if S.Kind = Task_Stack then
            declare
               First_Step : Boolean := True;
            begin
               for Step of Deepest_Chain (S.Node) loop
                  if not First_Step then
                     Put (",");
                  end if;
                  First_Step := False;
                  Put ("{""bytes"": " & Img (Step.Bytes)
                       & ", ""known"": " & Flag (Step.Known)
                       & ", ""function"": " & Json_Text (Str (Step.Name))
                       & ", ""note"": " & Json_Text (Str (Step.Note)) & "}");
               end loop;
            end;
         end if;
         Put ("], ""gaps"": ");
         Put_Gaps (S.Gaps);
         Put ("}");
      end loop;
      New_Line;
      Put_Line ("  ],");
      Put_Line ("  ""interrupts"": {""nesting_total"": " & Img (Nest_Bytes)
                & ", ""handlers"": [");
      First := True;
      for H of Handlers loop
         if not First then
            Put_Line (",");
         end if;
         First := False;
         Put ("    {""function"": " & Json_Text (Str (Nodes (H.Node).Display))
              & ", ""level"": " & Img (H.Level)
              & ", ""bytes"": " & Img (H.Bytes) & ", ""gaps"": ");
         Put_Gaps (H.Gaps);
         Put ("}");
      end loop;
      New_Line;
      Put_Line ("  ]},");
      Put ("  ""largest_frames"": [");
      First := True;
      for I of Heaviest (Top_Count) loop
         if not First then
            Put (",");
         end if;
         First := False;
         Put ("{""function"": " & Json_Text (Str (Nodes (I).Display))
              & ", ""bytes"": " & Img (Nodes (I).Frame)
              & ", ""location"": " & Json_Text (Str (Nodes (I).Location))
              & "}");
      end loop;
      Put_Line ("],");
      Put ("  ""never_analysed"": [");
      First := True;
      for I of Uncovered loop
         if not First then
            Put (",");
         end if;
         First := False;
         Put ("{""function"": " & Json_Text (Str (Nodes (I).Display))
              & ", ""depth"": " & Img (Depth (I))
              & ", ""location"": " & Json_Text (Str (Nodes (I).Location))
              & "}");
      end loop;
      Put_Line ("],");
      Put ("  ""warnings"": [");
      First := True;
      for W of Warnings loop
         if not First then
            Put (",");
         end if;
         First := False;
         Put (Json_Text (W));
      end loop;
      Put_Line ("]");
      Put_Line ("}");
   end Print_Json;

   procedure Print_Usage is
   begin
      Put_Line ("usage: WorstCaseStackAuditor [options] PATH...");
      Put_Line ("");
      Put_Line ("  PATH                a .ci file written by"
                & " gcc -fcallgraph-info=su,da, or a");
      Put_Line ("                      directory searched recursively"
                & " for *.ci");
      Put_Line ("  --policy FILE       entries, budgets and assumptions");
      Put_Line ("  --entry NAME[=BYTES]  add an entry point, optional budget");
      Put_Line ("  --format text|json  report format (default text)");
      Put_Line ("  --top N             rows in the frame and never analysed"
                & " lists (default 10)");
      Put_Line ("  --allow-incomplete  exit 0 when a bound has gaps but no"
                & " budget is exceeded");
      Put_Line ("  --help              this text");
      Put_Line ("");
      Put_Line ("exit: 0 every stack proven within budget, 1 a budget is"
                & " exceeded,");
      Put_Line ("      2 bad input or usage, 3 a bound has unresolved gaps");
   end Print_Usage;

   procedure Parse_Arguments is
      use Ada.Command_Line;
      I : Positive := 1;

      function Value_Of (Option : String) return String is
      begin
         if I = Argument_Count then
            raise Usage_Error with Option & " needs a value";
         end if;
         I := I + 1;
         return Argument (I);
      end Value_Of;
   begin
      while I <= Argument_Count loop
         declare
            Arg : constant String := Argument (I);
         begin
            if Arg = "--help" or else Arg = "-h" then
               Print_Usage;
               raise Usage_Error with "";
            elsif Arg = "--policy" then
               if Length (Policy_Path) > 0 then
                  raise Usage_Error with "--policy given twice";
               end if;
               Policy_Path := U (Value_Of (Arg));
            elsif Arg = "--entry" then
               declare
                  Spec : constant String := Value_Of (Arg);
                  Cut  : constant Natural :=
                    Ada.Strings.Fixed.Index (Spec, "=", Ada.Strings.Backward);
               begin
                  if Cut > Spec'First and then Cut < Spec'Last then
                     Add_Entry_Rule (Spec (Spec'First .. Cut - 1),
                                     "--entry", 0, Spec (Cut + 1 .. Spec'Last));
                  else
                     Add_Entry_Rule (Spec, "--entry", 0);
                  end if;
               end;
            elsif Arg = "--format" then
               declare
                  Name : constant String := Value_Of (Arg);
               begin
                  if Name = "text" then
                     Format := Text_Format;
                  elsif Name = "json" then
                     Format := Json_Format;
                  else
                     raise Usage_Error with "--format takes text or json";
                  end if;
               end;
            elsif Arg = "--top" then
               begin
                  Top_Count := Natural'Value (Value_Of (Arg));
               exception
                  when Constraint_Error =>
                     raise Usage_Error with "--top takes a number";
               end;
            elsif Arg = "--allow-incomplete" then
               Allow_Incomplete := True;
            elsif Arg'Length > 1 and then Arg (Arg'First) = '-' then
               raise Usage_Error with "unknown option " & Arg;
            else
               Input_Paths.Append (Arg);
            end if;
         end;
         I := I + 1;
      end loop;
      if Input_Paths.Is_Empty then
         raise Usage_Error with "no .ci file or directory given";
      end if;
   end Parse_Arguments;

   procedure Run is
      Files : String_Vectors.Vector;
      Count : Natural;
      Any_Fail, Any_Unproven : Boolean := False;
   begin
      Parse_Arguments;
      if Length (Policy_Path) > 0 then
         Load_Policy (Str (Policy_Path));
      end if;

      for Path of Input_Paths loop
         Collect_Files (Path, Files);
      end loop;
      if Files.Is_Empty then
         raise Input_Error with
           "no .ci files found, compile with -fcallgraph-info=su,da";
      end if;
      --  Sorted so the report does not depend on directory order.
      String_Sorting.Sort (Files);
      for Path of Files loop
         Load_File (Path);
      end loop;
      if Defined_Count = 0 then
         raise Input_Error with "the call graph defines no function";
      end if;

      Build_Display_Index;
      Apply_Policy;

      Count := Natural (Nodes.Length);
      Depth := new Amount_Array'(1 .. Count => 0);
      Next_Hop := new Natural_Array'(1 .. Count => 0);
      Scc_Of := new Natural_Array'(1 .. Count => 0);
      Cluster_Of := new Natural_Array'(1 .. Count => 0);
      Local := new Natural_Array'(1 .. Count => 0);
      Covered := new Boolean_Array'(1 .. Count => False);

      Compute_Depths;
      Evaluate;

      case Format is
         when Text_Format => Print_Text;
         when Json_Format => Print_Json;
      end case;

      for S of Stacks loop
         Any_Fail := Any_Fail or else S.Verdict = Fail;
         Any_Unproven := Any_Unproven or else not S.Proven;
      end loop;
      if Any_Fail then
         Ada.Command_Line.Set_Exit_Status (Exit_Over);
      elsif Any_Unproven and then not Allow_Incomplete then
         Ada.Command_Line.Set_Exit_Status (Exit_Incomplete);
      else
         Ada.Command_Line.Set_Exit_Status (Exit_Proven);
      end if;
   end Run;

begin
   Run;
exception
   when E : Usage_Error =>
      if Ada.Exceptions.Exception_Message (E)'Length > 0 then
         Put_Line (Standard_Error, "WorstCaseStackAuditor: "
                   & Ada.Exceptions.Exception_Message (E));
         Put_Line (Standard_Error, "try --help");
         Ada.Command_Line.Set_Exit_Status (Exit_Usage);
      else
         Ada.Command_Line.Set_Exit_Status (Exit_Proven);
      end if;
   when E : Input_Error =>
      Put_Line (Standard_Error, "WorstCaseStackAuditor: "
                & Ada.Exceptions.Exception_Message (E));
      Ada.Command_Line.Set_Exit_Status (Exit_Usage);
   when Storage_Error =>
      Put_Line (Standard_Error, "WorstCaseStackAuditor: out of memory or"
                & " stack, raise the limit with ulimit -s for very large"
                & " graphs");
      Ada.Command_Line.Set_Exit_Status (Exit_Usage);
end WorstCaseStackAuditor;
