// Generated from azerbaijani.sbl by Snowball 3.2.1 - https://snowballstem.org/

package org.tartarus.snowball.ext;

import org.tartarus.snowball.Among;

/**
 * This class implements the stemming algorithm defined by a snowball script.
 *
 * <p>Generated from azerbaijani.sbl by Snowball 3.2.1 - https://snowballstem.org/
 */
@SuppressWarnings("unused")
public class AzerbaijaniStemmer extends org.tartarus.snowball.SnowballStemmer {

  private static final Among[] a_0 = {
    new Among("qaraba\u011F", -1, -1), new Among("t\u00FCrkiy\u0259", -1, -1)
  };

  private static final Among[] a_1 = {new Among("y", -1, 2), new Among("\u011F", -1, 1)};

  private static final char[] g_vowel = {
    17, 65, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 32, 8, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    1
  };

  private static final char[] g_back_vowel = {
    1, 64, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1
  };

  private static final char[] g_front_vowel = {
    17, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 130, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 16
  };

  private static final char[] g_ai_vowel = {
    1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1
  };

  private static final char[] g_ei_vowel = {
    17, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 16
  };

  private static final char[] g_ou_vowel = {65};

  private static final char[] g_round_front_vowel = {65};

  private static final char[] g_n_buffer_vowel = {
    17, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 130, 0, 0, 0, 0, 0, 0, 16, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 16
  };

  private static final char[] g_soft_vowel = {
    1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1
  };

  private int I_p5;
  private int I_p4;

  private boolean r_n_buffer() {
    lab0:
    {
      lab1:
      {
        if (!(in_grouping_b(g_n_buffer_vowel, 101, 601))) {
          break lab1;
        }
        break lab0;
      }
      if (!(eq_s_b("ya"))) {
        return false;
      }
    }
    return true;
  }

  private boolean r_possible_buffer() {
    lab0:
    {
      int v_1 = limit - cursor;
      lab1:
      {
        if (!(eq_s_b("s"))) {
          break lab1;
        }
        if (!(in_grouping_b(g_vowel, 97, 601))) {
          break lab1;
        }
        break lab0;
      }
      cursor = limit - v_1;
      lab2:
      {
        if (!(eq_s_b("y"))) {
          break lab2;
        }
        if (!(in_grouping_b(g_vowel, 97, 601))) {
          break lab2;
        }
        break lab0;
      }
      cursor = limit - v_1;
      if (!(eq_s_b("n"))) {
        return false;
      }
      if (!r_n_buffer()) {
        return false;
      }
    }
    return true;
  }

  private boolean r_R_one() {
    lab0:
    {
      int v_1 = limit - cursor;
      lab1:
      {
        int v_2 = limit - cursor;
        if (!r_possible_buffer()) {
          break lab1;
        }
        cursor = limit - v_2;
        if (I_p5 > cursor) {
          break lab1;
        }
        break lab0;
      }
      cursor = limit - v_1;
      {
        int v_3 = limit - cursor;
        lab2:
        {
          int v_4 = limit - cursor;
          if (!r_possible_buffer()) {
            break lab2;
          }
          cursor = limit - v_4;
          return false;
        }
        cursor = limit - v_3;
      }
      if (I_p4 > cursor) {
        return false;
      }
    }
    return true;
  }

  private boolean r_A() {
    lab0:
    {
      int v_1 = limit - cursor;
      lab1:
      {
        if (!(eq_s_b("a"))) {
          break lab1;
        }
        int v_2 = limit - cursor;
        if (!go_out_grouping_b(g_vowel, 97, 601)) {
          break lab1;
        }
        if (!(in_grouping_b(g_back_vowel, 97, 305))) {
          break lab1;
        }
        cursor = limit - v_2;
        break lab0;
      }
      cursor = limit - v_1;
      if (!(eq_s_b("\u0259"))) {
        return false;
      }
      int v_3 = limit - cursor;
      if (!go_out_grouping_b(g_vowel, 97, 601)) {
        return false;
      }
      if (!(in_grouping_b(g_front_vowel, 101, 601))) {
        return false;
      }
      cursor = limit - v_3;
    }
    return true;
  }

  private boolean r_I() {
    lab0:
    {
      int v_1 = limit - cursor;
      lab1:
      {
        if (!(eq_s_b("\u0131"))) {
          break lab1;
        }
        int v_2 = limit - cursor;
        if (!go_out_grouping_b(g_vowel, 97, 601)) {
          break lab1;
        }
        if (!(in_grouping_b(g_ai_vowel, 97, 305))) {
          break lab1;
        }
        cursor = limit - v_2;
        break lab0;
      }
      cursor = limit - v_1;
      lab2:
      {
        if (!(eq_s_b("i"))) {
          break lab2;
        }
        int v_3 = limit - cursor;
        if (!go_out_grouping_b(g_vowel, 97, 601)) {
          break lab2;
        }
        if (!(in_grouping_b(g_ei_vowel, 101, 601))) {
          break lab2;
        }
        cursor = limit - v_3;
        break lab0;
      }
      cursor = limit - v_1;
      lab3:
      {
        if (!(eq_s_b("u"))) {
          break lab3;
        }
        int v_4 = limit - cursor;
        if (!go_out_grouping_b(g_vowel, 97, 601)) {
          break lab3;
        }
        if (!(in_grouping_b(g_ou_vowel, 111, 117))) {
          break lab3;
        }
        cursor = limit - v_4;
        break lab0;
      }
      cursor = limit - v_1;
      if (!(eq_s_b("\u00FC"))) {
        return false;
      }
      int v_5 = limit - cursor;
      if (!go_out_grouping_b(g_vowel, 97, 601)) {
        return false;
      }
      if (!(in_grouping_b(g_round_front_vowel, 246, 252))) {
        return false;
      }
      cursor = limit - v_5;
    }
    return true;
  }

  @Override
  public boolean stem() {
    int among_var;
    boolean B_vowel_ending;
    int I_protect;
    int I_p2;
    lab0:
    {
      int v_1 = cursor;
      lab1:
      {
        bra = cursor;
        if (!(eq_s("\u0131"))) {
          break lab1;
        }
        ket = cursor;
        slice_from("i");
      }
      cursor = v_1;
      int v_2 = cursor;
      lab2:
      {
        while (true) {
          int v_3 = cursor;
          lab3:
          {
            golab4:
            while (true) {
              int v_4 = cursor;
              lab5:
              {
                if (!(eq_s("i"))) {
                  break lab5;
                }
                bra = cursor;
                if (!(eq_s("\u0307"))) {
                  break lab5;
                }
                ket = cursor;
                slice_del();
                cursor = v_4;
                break golab4;
              }
              cursor = v_4;
              if (cursor >= limit) {
                break lab3;
              }
              cursor++;
            }
            continue;
          }
          cursor = v_3;
          break;
        }
      }
      cursor = v_2;
    }
    B_vowel_ending = false;
    int v_5 = cursor;
    for (int v_6 = 2; v_6 > 0; v_6--) {
      if (!go_out_grouping(g_vowel, 97, 601)) {
        return false;
      }
      cursor++;
    }
    cursor = v_5;
    lab6:
    {
      I_p2 = limit;
      I_p4 = limit;
      I_p5 = limit;
      int v_7 = cursor;
      lab7:
      {
        {
          int c = cursor + 2;
          if (c > limit) {
            break lab7;
          }
          cursor = c;
        }
        I_p2 = cursor;
      }
      cursor = v_7;
      int v_8 = cursor;
      lab8:
      {
        {
          int c = cursor + 4;
          if (c > limit) {
            break lab8;
          }
          cursor = c;
        }
        I_p4 = cursor;
      }
      cursor = v_8;
      int v_9 = cursor;
      lab9:
      {
        {
          int c = cursor + 5;
          if (c > limit) {
            break lab9;
          }
          cursor = c;
        }
        I_p5 = cursor;
      }
      cursor = v_9;
      I_protect = 0;
      int v_10 = cursor;
      lab10:
      {
        if (find_among(a_0) == 0) {
          break lab10;
        }
        I_protect = cursor;
      }
      cursor = v_10;
      lab11:
      {
        if (I_p2 >= I_protect) {
          break lab11;
        }
        I_p2 = I_protect;
      }
      lab12:
      {
        if (I_p4 >= I_protect) {
          break lab12;
        }
        I_p4 = I_protect;
      }
      lab13:
      {
        if (I_p5 >= I_protect) {
          break lab13;
        }
        I_p5 = I_protect;
      }
    }
    limit_backward = cursor;
    cursor = limit;
    lab14:
    {
      int v_11 = limit - cursor;
      lab15:
      {
        ket = cursor;
        if (!(eq_s_b("r"))) {
          break lab15;
        }
        if (!r_I()) {
          break lab15;
        }
        if (!(eq_s_b("d"))) {
          break lab15;
        }
        if (I_p2 > cursor) {
          break lab15;
        }
        bra = cursor;
        slice_del();
        B_vowel_ending = false;
      }
      cursor = limit - v_11;
      int v_12 = limit - cursor;
      lab16:
      {
        ket = cursor;
        lab17:
        {
          int v_13 = limit - cursor;
          lab18:
          {
            if (!(eq_s_b("k\u0131"))) {
              break lab18;
            }
            int v_14 = limit - cursor;
            if (!(eq_s_b("da"))) {
              break lab18;
            }
            cursor = limit - v_14;
            break lab17;
          }
          cursor = limit - v_13;
          if (!(eq_s_b("ki"))) {
            break lab16;
          }
          int v_15 = limit - cursor;
          if (!(eq_s_b("d\u0259"))) {
            break lab16;
          }
          cursor = limit - v_15;
        }
        bra = cursor;
        slice_del();
        B_vowel_ending = false;
      }
      cursor = limit - v_12;
      int v_16 = limit - cursor;
      lab19:
      {
        lab20:
        {
          int v_17 = limit - cursor;
          lab21:
          {
            ket = cursor;
            lab22:
            {
              int v_18 = limit - cursor;
              lab23:
              {
                if (!(eq_s_b("n"))) {
                  break lab23;
                }
                if (!r_A()) {
                  break lab23;
                }
                if (!(eq_s_b("nd"))) {
                  break lab23;
                }
                break lab22;
              }
              cursor = limit - v_18;
              lab24:
              {
                if (!r_A()) {
                  break lab24;
                }
                if (!(eq_s_b("nd"))) {
                  break lab24;
                }
                break lab22;
              }
              cursor = limit - v_18;
              lab25:
              {
                if (!(eq_s_b("n"))) {
                  break lab25;
                }
                if (!r_I()) {
                  break lab25;
                }
                if (!(eq_s_b("n"))) {
                  break lab25;
                }
                break lab22;
              }
              cursor = limit - v_18;
              lab26:
              {
                if (!r_A()) {
                  break lab26;
                }
                if (!(eq_s_b("n"))) {
                  break lab26;
                }
                break lab22;
              }
              cursor = limit - v_18;
              if (!r_I()) {
                break lab21;
              }
              if (!(eq_s_b("n"))) {
                break lab21;
              }
            }
            bra = cursor;
            int v_19 = limit - cursor;
            lab27:
            {
              int v_20 = limit - cursor;
              lab28:
              {
                if (!r_I()) {
                  break lab28;
                }
                if (!(eq_s_b("r"))) {
                  break lab28;
                }
                if (!r_A()) {
                  break lab28;
                }
                if (!(eq_s_b("l"))) {
                  break lab28;
                }
                break lab27;
              }
              cursor = limit - v_20;
              if (!r_I()) {
                break lab21;
              }
              lab29:
              {
                int v_21 = limit - cursor;
                lab30:
                {
                  if (!(eq_s_b("s"))) {
                    break lab30;
                  }
                  int v_22 = limit - cursor;
                  if (!(in_grouping_b(g_vowel, 97, 601))) {
                    break lab30;
                  }
                  cursor = limit - v_22;
                  break lab29;
                }
                cursor = limit - v_21;
                int v_23 = limit - cursor;
                if (!(out_grouping_b(g_vowel, 97, 601))) {
                  break lab21;
                }
                cursor = limit - v_23;
              }
              if (I_p2 > cursor) {
                break lab21;
              }
            }
            cursor = limit - v_19;
            slice_del();
            B_vowel_ending = false;
            break lab20;
          }
          cursor = limit - v_17;
          lab31:
          {
            ket = cursor;
            lab32:
            {
              int v_24 = limit - cursor;
              lab33:
              {
                if (!(eq_s_b("n"))) {
                  break lab33;
                }
                if (!r_A()) {
                  break lab33;
                }
                if (!(eq_s_b("d"))) {
                  break lab33;
                }
                if (I_p2 > cursor) {
                  break lab33;
                }
                break lab32;
              }
              cursor = limit - v_24;
              lab34:
              {
                if (!r_A()) {
                  break lab34;
                }
                if (!(eq_s_b("d"))) {
                  break lab34;
                }
                if (I_p2 > cursor) {
                  break lab34;
                }
                break lab32;
              }
              cursor = limit - v_24;
              lab35:
              {
                if (!r_A()) {
                  break lab35;
                }
                if (!(eq_s_b("l"))) {
                  break lab35;
                }
                lab36:
                {
                  int v_25 = limit - cursor;
                  lab37:
                  {
                    if (!(eq_s_b("y"))) {
                      break lab37;
                    }
                    int v_26 = limit - cursor;
                    if (!(in_grouping_b(g_vowel, 97, 601))) {
                      break lab37;
                    }
                    cursor = limit - v_26;
                    if (I_p4 > cursor) {
                      break lab37;
                    }
                    break lab36;
                  }
                  cursor = limit - v_25;
                  int v_27 = limit - cursor;
                  if (!(out_grouping_b(g_vowel, 97, 601))) {
                    break lab35;
                  }
                  cursor = limit - v_27;
                  if (I_p4 > cursor) {
                    break lab35;
                  }
                }
                break lab32;
              }
              cursor = limit - v_24;
              lab38:
              {
                if (!(eq_s_b("n"))) {
                  break lab38;
                }
                if (!r_I()) {
                  break lab38;
                }
                if (!(eq_s_b("n"))) {
                  break lab38;
                }
                int v_28 = limit - cursor;
                if (!r_n_buffer()) {
                  break lab38;
                }
                cursor = limit - v_28;
                if (I_p4 > cursor) {
                  break lab38;
                }
                break lab32;
              }
              cursor = limit - v_24;
              lab39:
              {
                if (!r_A()) {
                  break lab39;
                }
                if (!(eq_s_b("y"))) {
                  break lab39;
                }
                int v_29 = limit - cursor;
                if (!(in_grouping_b(g_vowel, 97, 601))) {
                  break lab39;
                }
                cursor = limit - v_29;
                if (I_p4 > cursor) {
                  break lab39;
                }
                break lab32;
              }
              cursor = limit - v_24;
              if (!r_I()) {
                break lab31;
              }
              if (!(eq_s_b("n"))) {
                break lab31;
              }
              int v_30 = limit - cursor;
              if (!r_n_buffer()) {
                break lab31;
              }
              cursor = limit - v_30;
              if (I_p4 > cursor) {
                break lab31;
              }
            }
            bra = cursor;
            slice_del();
            B_vowel_ending = false;
            break lab20;
          }
          cursor = limit - v_17;
          ket = cursor;
          lab40:
          {
            int v_31 = limit - cursor;
            lab41:
            {
              if (!(eq_s_b("n"))) {
                break lab41;
              }
              if (!r_I()) {
                break lab41;
              }
              int v_32 = limit - cursor;
              if (!(out_grouping_b(g_vowel, 97, 601))) {
                break lab41;
              }
              cursor = limit - v_32;
              if (I_p4 > cursor) {
                break lab41;
              }
              break lab40;
            }
            cursor = limit - v_31;
            if (!r_A()) {
              break lab19;
            }
            int v_33 = limit - cursor;
            if (!(out_grouping_b(g_vowel, 97, 601))) {
              break lab19;
            }
            cursor = limit - v_33;
            if (!r_R_one()) {
              break lab19;
            }
          }
          bra = cursor;
          slice_del();
          B_vowel_ending = true;
        }
      }
      cursor = limit - v_16;
      int v_34 = limit - cursor;
      lab42:
      {
        lab43:
        {
          int v_35 = limit - cursor;
          lab44:
          {
            ket = cursor;
            lab45:
            {
              int v_36 = limit - cursor;
              lab46:
              {
                if (!r_I()) {
                  break lab46;
                }
                if (!(eq_s_b("r"))) {
                  break lab46;
                }
                if (!r_A()) {
                  break lab46;
                }
                if (!(eq_s_b("l"))) {
                  break lab46;
                }
                if (I_p2 > cursor) {
                  break lab46;
                }
                break lab45;
              }
              cursor = limit - v_36;
              if (!r_I()) {
                break lab44;
              }
              if (!(eq_s_b("s"))) {
                break lab44;
              }
              int v_37 = limit - cursor;
              if (!(in_grouping_b(g_vowel, 97, 601))) {
                break lab44;
              }
              cursor = limit - v_37;
              {
                int v_38 = limit - cursor;
                lab47:
                {
                  int v_39 = limit - cursor;
                  if (!(eq_s_b("\u015F\u00FCna"))) {
                    break lab47;
                  }
                  cursor = limit - v_39;
                  break lab44;
                }
                cursor = limit - v_38;
              }
              if (I_p4 > cursor) {
                break lab44;
              }
            }
            bra = cursor;
            slice_del();
            B_vowel_ending = false;
            break lab43;
          }
          cursor = limit - v_35;
          ket = cursor;
          if (!r_I()) {
            break lab42;
          }
          int v_40 = limit - cursor;
          if (!(out_grouping_b(g_vowel, 97, 601))) {
            break lab42;
          }
          cursor = limit - v_40;
          if (!r_R_one()) {
            break lab42;
          }
          bra = cursor;
          slice_del();
          B_vowel_ending = true;
        }
      }
      cursor = limit - v_34;
      int v_41 = limit - cursor;
      lab48:
      {
        ket = cursor;
        if (!(eq_s_b("r"))) {
          break lab48;
        }
        if (!r_A()) {
          break lab48;
        }
        if (!(eq_s_b("l"))) {
          break lab48;
        }
        if (I_p2 > cursor) {
          break lab48;
        }
        bra = cursor;
        slice_del();
        B_vowel_ending = false;
      }
      cursor = limit - v_41;
      int v_42 = limit - cursor;
      lab49:
      {
        ket = cursor;
        lab50:
        {
          int v_43 = limit - cursor;
          lab51:
          {
            if (!r_A()) {
              break lab51;
            }
            break lab50;
          }
          cursor = limit - v_43;
          if (!r_I()) {
            break lab49;
          }
        }
        int v_44 = limit - cursor;
        if (!(out_grouping_b(g_vowel, 97, 601))) {
          break lab49;
        }
        cursor = limit - v_44;
        if (!r_R_one()) {
          break lab49;
        }
        bra = cursor;
        slice_del();
        B_vowel_ending = false;
      }
      cursor = limit - v_42;
    }
    int v_45 = limit - cursor;
    lab52:
    {
      if (!B_vowel_ending) {
        break lab52;
      }
      ket = cursor;
      among_var = find_among_b(a_1);
      if (among_var == 0) {
        break lab52;
      }
      bra = cursor;
      if (I_protect > cursor) {
        break lab52;
      }
      int v_46 = limit - cursor;
      if (!go_out_grouping_b(g_vowel, 97, 601)) {
        break lab52;
      }
      cursor--;
      if (!go_out_grouping_b(g_vowel, 97, 601)) {
        break lab52;
      }
      cursor--;
      cursor = limit - v_46;
      switch (among_var) {
        case 1:
          slice_from("q");
          break;
        case 2:
          int v_47 = limit - cursor;
          if (!(in_grouping_b(g_soft_vowel, 105, 601))) {
            break lab52;
          }
          cursor = limit - v_47;
          slice_from("k");
          break;
      }
    }
    cursor = limit - v_45;
    cursor = limit_backward;
    return true;
  }

  @Override
  public boolean equals(Object o) {
    return o instanceof AzerbaijaniStemmer;
  }

  @Override
  public int hashCode() {
    return AzerbaijaniStemmer.class.getName().hashCode();
  }
}
