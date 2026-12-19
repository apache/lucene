// Generated from yiddish.sbl by Snowball 3.2.1 - https://snowballstem.org/

package org.tartarus.snowball.ext;

import org.tartarus.snowball.Among;

/**
 * This class implements the stemming algorithm defined by a snowball script.
 *
 * <p>Generated from yiddish.sbl by Snowball 3.2.1 - https://snowballstem.org/
 */
@SuppressWarnings("unused")
public class YiddishStemmer extends org.tartarus.snowball.SnowballStemmer {

  private static final Among[] a_0 = {
    new Among("\u05B0", -1, 12),
    new Among("\u05B1", -1, 12),
    new Among("\u05B2", -1, 12),
    new Among("\u05B3", -1, 12),
    new Among("\u05B4", -1, 12),
    new Among("\u05B5", -1, 12),
    new Among("\u05B6", -1, 12),
    new Among("\u05B7", -1, 12),
    new Among("\u05B8", -1, 12),
    new Among("\u05B9", -1, 12),
    new Among("\u05BB", -1, 12),
    new Among("\u05BC", -1, 12),
    new Among("\u05BF", -1, 12),
    new Among("\u05C1", -1, 12),
    new Among("\u05C2", -1, 12),
    new Among("\u05D5\u05D5", -1, 2),
    new Among("\u05D5\u05D5\u05BC", 15, 1),
    new Among("\u05D5\u05D9", -1, 4),
    new Among("\u05D5\u05D9\u05B4", 17, 3),
    new Among("\u05D9\u05D9", -1, 6),
    new Among("\u05D9\u05D9\u05B4", 19, 5),
    new Among("\u05DA", -1, 7),
    new Among("\u05DD", -1, 8),
    new Among("\u05DF", -1, 9),
    new Among("\u05E3", -1, 10),
    new Among("\u05E5", -1, 11)
  };

  private static final Among[] a_1 = {
    new Among("\u05D0\u05D3\u05D5\u05E8\u05DB", -1, -1),
    new Among("\u05D0\u05D4\u05D9\u05E0", -1, -1),
    new Among("\u05D0\u05D4\u05E2\u05E8", -1, -1),
    new Among("\u05D0\u05D4\u05F2\u05DE", -1, -1),
    new Among("\u05D0\u05D5\u05DE", -1, -1),
    new Among("\u05D0\u05D5\u05E0\u05D8\u05E2\u05E8", -1, -1),
    new Among("\u05D0\u05D9\u05D1\u05E2\u05E8", -1, -1),
    new Among("\u05D0\u05E0", -1, -1),
    new Among("\u05D0\u05E0\u05D8", 7, -1),
    new Among("\u05D0\u05E0\u05D8\u05E7\u05E2\u05D2\u05E0", 8, -1),
    new Among("\u05D0\u05E0\u05D9\u05D3\u05E2\u05E8", 7, -1),
    new Among("\u05D0\u05E4", -1, -1),
    new Among("\u05D0\u05E4\u05D9\u05E8", 11, -1),
    new Among("\u05D0\u05E7\u05E2\u05D2\u05E0", -1, -1),
    new Among("\u05D0\u05E8\u05D0\u05E4", -1, -1),
    new Among("\u05D0\u05E8\u05D5\u05DE", -1, -1),
    new Among("\u05D0\u05E8\u05D5\u05E0\u05D8\u05E2\u05E8", -1, -1),
    new Among("\u05D0\u05E8\u05D9\u05D1\u05E2\u05E8", -1, -1),
    new Among("\u05D0\u05E8\u05F1\u05E1", -1, -1),
    new Among("\u05D0\u05E8\u05F1\u05E4", -1, -1),
    new Among("\u05D0\u05E8\u05F2\u05E0", -1, -1),
    new Among("\u05D0\u05F0\u05E2\u05E7", -1, -1),
    new Among("\u05D0\u05F1\u05E1", -1, -1),
    new Among("\u05D0\u05F1\u05E4", -1, -1),
    new Among("\u05D0\u05F2\u05E0", -1, -1),
    new Among("\u05D1\u05D0", -1, -1),
    new Among("\u05D1\u05F2", -1, -1),
    new Among("\u05D3\u05D5\u05E8\u05DB", -1, -1),
    new Among("\u05D3\u05E2\u05E8", -1, -1),
    new Among("\u05DE\u05D9\u05D8", -1, -1),
    new Among("\u05E0\u05D0\u05DB", -1, -1),
    new Among("\u05E4\u05D0\u05E8", -1, -1),
    new Among("\u05E4\u05D0\u05E8\u05D1\u05F2", 31, -1),
    new Among("\u05E4\u05D0\u05E8\u05F1\u05E1", 31, -1),
    new Among("\u05E4\u05D5\u05E0\u05D0\u05E0\u05D3\u05E2\u05E8", -1, -1),
    new Among("\u05E6\u05D5", -1, -1),
    new Among("\u05E6\u05D5\u05D6\u05D0\u05DE\u05E2\u05E0", 35, -1),
    new Among("\u05E6\u05D5\u05E0\u05F1\u05E4", 35, -1),
    new Among("\u05E6\u05D5\u05E8\u05D9\u05E7", 35, -1),
    new Among("\u05E6\u05E2", -1, -1)
  };

  private static final Among[] a_2 = {
    new Among("\u05D2\u05E0", -1, -1),
    new Among("\u05E7\u05D8", -1, -1),
    new Among("\u05E7\u05E0", -1, -1)
  };

  private static final Among[] a_3 = {
    new Among("\u05D2\u05E2", -1, 2),
    new Among("\u05D2\u05E2\u05D1\u05E0", 0, 1),
    new Among("\u05E6\u05D5", -1, 3)
  };

  private static final Among[] a_4 = {
    new Among("\u05D3\u05D6\u05E9", -1, -1),
    new Among("\u05E9\u05D8\u05E8", -1, -1),
    new Among("\u05E9\u05D8\u05E9", -1, -1),
    new Among("\u05E9\u05E4\u05E8", -1, -1)
  };

  private static final Among[] a_5 = {
    new Among("\u05E7\u05DC\u05D9\u05D1", -1, 9),
    new Among("\u05E8\u05D9\u05D1", -1, 10),
    new Among("\u05D8\u05E8\u05D9\u05D1", 1, 7),
    new Among("\u05E9\u05E8\u05D9\u05D1", 1, 15),
    new Among("\u05D4\u05F1\u05D1", -1, 23),
    new Among("\u05E9\u05F0\u05D9\u05D2", -1, 12),
    new Among("\u05D2\u05D0\u05E0\u05D2", -1, 1),
    new Among("\u05D6\u05D5\u05E0\u05D2", -1, 18),
    new Among("\u05E9\u05DC\u05D5\u05E0\u05D2", -1, 21),
    new Among("\u05E6\u05F0\u05D5\u05E0\u05D2", -1, 20),
    new Among("\u05D1\u05F1\u05D2", -1, 22),
    new Among("\u05D1\u05D5\u05E0\u05D3", -1, 16),
    new Among("\u05F0\u05D9\u05D6", -1, 6),
    new Among("\u05D1\u05D9\u05D8", -1, 4),
    new Among("\u05DC\u05D9\u05D8", -1, 8),
    new Among("\u05DE\u05D9\u05D8", -1, 3),
    new Among("\u05E9\u05E0\u05D9\u05D8", -1, 14),
    new Among("\u05E0\u05D5\u05DE", -1, 2),
    new Among("\u05E9\u05D8\u05D0\u05E0", -1, 25),
    new Among("\u05D1\u05D9\u05E1", -1, 5),
    new Among("\u05E9\u05DE\u05D9\u05E1", -1, 13),
    new Among("\u05E8\u05D9\u05E1", -1, 11),
    new Among("\u05D8\u05E8\u05D5\u05E0\u05E7", -1, 19),
    new Among("\u05E4\u05D0\u05E8\u05DC\u05F1\u05E8", -1, 24),
    new Among("\u05E9\u05F0\u05F1\u05E8", -1, 26),
    new Among("\u05F0\u05D5\u05D8\u05E9", -1, 17)
  };

  private static final Among[] a_6 = {
    new Among("\u05D5\u05E0\u05D2", -1, 1),
    new Among("\u05E1\u05D8\u05D5", -1, 1),
    new Among("\u05D8", -1, 1),
    new Among("\u05D1\u05E8\u05D0\u05DB\u05D8", 2, 31),
    new Among("\u05E1\u05D8", 2, 1),
    new Among("\u05D9\u05E1\u05D8", 4, 33),
    new Among("\u05E2\u05D8", 2, 1),
    new Among("\u05E9\u05D0\u05E4\u05D8", 2, 1),
    new Among("\u05D4\u05F2\u05D8", 2, 1),
    new Among("\u05E7\u05F2\u05D8", 2, 1),
    new Among("\u05D9\u05E7\u05F2\u05D8", 9, 1),
    new Among("\u05DC\u05E2\u05DB", -1, 1),
    new Among("\u05E2\u05DC\u05E2\u05DB", 11, 1),
    new Among("\u05D9\u05D6\u05DE", -1, 1),
    new Among("\u05D9\u05DE", -1, 1),
    new Among("\u05E2\u05DE", -1, 1),
    new Among("\u05E2\u05E0\u05E2\u05DE", 15, 3),
    new Among("\u05D8\u05E2\u05E0\u05E2\u05DE", 16, 4),
    new Among("\u05E0", -1, 1),
    new Among("\u05E7\u05DC\u05D9\u05D1\u05E0", 18, 14),
    new Among("\u05E8\u05D9\u05D1\u05E0", 18, 15),
    new Among("\u05D8\u05E8\u05D9\u05D1\u05E0", 20, 12),
    new Among("\u05E9\u05E8\u05D9\u05D1\u05E0", 20, 7),
    new Among("\u05D4\u05F1\u05D1\u05E0", 18, 27),
    new Among("\u05E9\u05F0\u05D9\u05D2\u05E0", 18, 17),
    new Among("\u05D6\u05D5\u05E0\u05D2\u05E0", 18, 22),
    new Among("\u05E9\u05DC\u05D5\u05E0\u05D2\u05E0", 18, 25),
    new Among("\u05E6\u05F0\u05D5\u05E0\u05D2\u05E0", 18, 24),
    new Among("\u05D1\u05F1\u05D2\u05E0", 18, 26),
    new Among("\u05D1\u05D5\u05E0\u05D3\u05E0", 18, 20),
    new Among("\u05F0\u05D9\u05D6\u05E0", 18, 11),
    new Among("\u05D8\u05E0", 18, 4),
    new Among("GE\u05D1\u05D9\u05D8\u05E0", 31, 9),
    new Among("GE\u05DC\u05D9\u05D8\u05E0", 31, 13),
    new Among("GE\u05DE\u05D9\u05D8\u05E0", 31, 8),
    new Among("\u05E9\u05E0\u05D9\u05D8\u05E0", 31, 19),
    new Among("\u05E1\u05D8\u05E0", 31, 1),
    new Among("\u05D9\u05E1\u05D8\u05E0", 36, 1),
    new Among("\u05E2\u05D8\u05E0", 31, 1),
    new Among("GE\u05D1\u05D9\u05E1\u05E0", 18, 10),
    new Among("\u05E9\u05DE\u05D9\u05E1\u05E0", 18, 18),
    new Among("GE\u05E8\u05D9\u05E1\u05E0", 18, 16),
    new Among("\u05E2\u05E0", 18, 1),
    new Among("\u05D2\u05D0\u05E0\u05D2\u05E2\u05E0", 42, 5),
    new Among("\u05E2\u05DC\u05E2\u05E0", 42, 1),
    new Among("\u05E0\u05D5\u05DE\u05E2\u05E0", 42, 6),
    new Among("\u05D9\u05D6\u05DE\u05E2\u05E0", 42, 1),
    new Among("\u05E9\u05D8\u05D0\u05E0\u05E2\u05E0", 42, 29),
    new Among("\u05D8\u05E8\u05D5\u05E0\u05E7\u05E0", 18, 23),
    new Among("\u05E4\u05D0\u05E8\u05DC\u05F1\u05E8\u05E0", 18, 28),
    new Among("\u05E9\u05F0\u05F1\u05E8\u05E0", 18, 30),
    new Among("\u05F0\u05D5\u05D8\u05E9\u05E0", 18, 21),
    new Among("\u05D2\u05F2\u05E0", 18, 5),
    new Among("\u05E1", -1, 1),
    new Among("\u05D8\u05E1", 53, 4),
    new Among("\u05E2\u05D8\u05E1", 54, 1),
    new Among("\u05E0\u05E1", 53, 1),
    new Among("\u05D8\u05E0\u05E1", 56, 4),
    new Among("\u05E2\u05E0\u05E1", 56, 3),
    new Among("\u05E2\u05E1", 53, 1),
    new Among("\u05D9\u05E2\u05E1", 59, 2),
    new Among("\u05E2\u05DC\u05E2\u05E1", 59, 1),
    new Among("\u05E2\u05E8\u05E1", 53, 1),
    new Among("\u05E2\u05E0\u05E2\u05E8\u05E1", 62, 1),
    new Among("\u05E2", -1, 1),
    new Among("\u05D8\u05E2", 64, 4),
    new Among("\u05E1\u05D8\u05E2", 65, 1),
    new Among("\u05E2\u05D8\u05E2", 65, 1),
    new Among("\u05D9\u05E2", 64, -1),
    new Among("\u05E2\u05DC\u05E2", 64, 1),
    new Among("\u05E2\u05E0\u05E2", 64, 3),
    new Among("\u05D8\u05E2\u05E0\u05E2", 70, 4),
    new Among("\u05E2\u05E8", -1, 1),
    new Among("\u05D8\u05E2\u05E8", 72, 4),
    new Among("\u05E1\u05D8\u05E2\u05E8", 73, 1),
    new Among("\u05E2\u05D8\u05E2\u05E8", 73, 1),
    new Among("\u05E2\u05E0\u05E2\u05E8", 72, 3),
    new Among("\u05D8\u05E2\u05E0\u05E2\u05E8", 76, 4),
    new Among("\u05D5\u05EA", -1, 32)
  };

  private static final Among[] a_7 = {
    new Among("\u05D5\u05E0\u05D2", -1, -1),
    new Among("\u05E9\u05D0\u05E4\u05D8", -1, -1),
    new Among("\u05D4\u05F2\u05D8", -1, -1),
    new Among("\u05E7\u05F2\u05D8", -1, -1),
    new Among("\u05D9\u05E7\u05F2\u05D8", 3, -1),
    new Among("\u05DC", -1, 1)
  };

  private static final Among[] a_8 = {
    new Among("\u05D9\u05D2", -1, 1),
    new Among("\u05D9\u05E7", -1, 1),
    new Among("\u05D3\u05D9\u05E7", 1, 1),
    new Among("\u05E0\u05D3\u05D9\u05E7", 2, 1),
    new Among("\u05E2\u05E0\u05D3\u05D9\u05E7", 3, 1),
    new Among("\u05D1\u05DC\u05D9\u05E7", 1, -1),
    new Among("\u05D2\u05DC\u05D9\u05E7", 1, -1),
    new Among("\u05E0\u05D9\u05E7", 1, 1),
    new Among("\u05D9\u05E9", -1, 1)
  };

  private static final char[] g_vowel = {33, 2, 4, 0, 6};

  private static final char[] g_consonant = {239, 172, 233, 131};

  @Override
  public boolean stem() {
    int among_var;
    int I_x;
    int I_p1;
    lab0:
    {
      int v_1 = cursor;
      lab1:
      {
        while (true) {
          int v_2 = cursor;
          lab2:
          {
            golab3:
            while (true) {
              int v_3 = cursor;
              lab4:
              {
                bra = cursor;
                among_var = find_among(a_0);
                if (among_var == 0) {
                  break lab4;
                }
                ket = cursor;
                switch (among_var) {
                  case 1:
                    slice_from("\u05D5\u05D5");
                    break;
                  case 2:
                    slice_from("\u05F0");
                    break;
                  case 3:
                    slice_from("\u05D5\u05D9");
                    break;
                  case 4:
                    slice_from("\u05F1");
                    break;
                  case 5:
                    slice_from("\u05D9\u05D9");
                    break;
                  case 6:
                    slice_from("\u05F2");
                    break;
                  case 7:
                    slice_from("\u05DB");
                    break;
                  case 8:
                    slice_from("\u05DE");
                    break;
                  case 9:
                    slice_from("\u05E0");
                    break;
                  case 10:
                    slice_from("\u05E4");
                    break;
                  case 11:
                    slice_from("\u05E6");
                    break;
                  case 12:
                    slice_del();
                    break;
                }
                break golab3;
              }
              cursor = v_3;
              if (cursor >= limit) {
                break lab2;
              }
              cursor++;
            }
            continue;
          }
          cursor = v_2;
          break;
        }
      }
      cursor = v_1;
    }
    int v_4 = cursor;
    lab5:
    {
      I_p1 = limit;
      int v_5 = cursor;
      lab6:
      {
        bra = cursor;
        if (!(eq_s("\u05D2\u05E2"))) {
          cursor = v_5;
          break lab6;
        }
        ket = cursor;
        {
          int v_6 = cursor;
          lab7:
          {
            lab8:
            {
              lab9:
              {
                if (!(eq_s("\u05DC\u05D8"))) {
                  break lab9;
                }
                break lab8;
              }
              lab10:
              {
                if (!(eq_s("\u05D1\u05E0"))) {
                  break lab10;
                }
                break lab8;
              }
              if (cursor < limit) {
                break lab7;
              }
            }
            cursor = v_5;
            break lab6;
          }
          cursor = v_6;
        }
        slice_from("GE");
      }
      int v_7 = cursor;
      lab11:
      {
        if (find_among(a_1) == 0) {
          cursor = v_7;
          break lab11;
        }
        bra = cursor;
        among_var = find_among(a_3);
        if (among_var == 0) {
          cursor = v_7;
          break lab11;
        }
        ket = cursor;
        switch (among_var) {
          case 1:
            cursor = v_7;
            break lab11;
          case 2:
            slice_from("GE");
            break;
          case 3:
            {
              int v_8 = cursor;
              lab12:
              {
                if (find_among(a_2) == 0) {
                  break lab12;
                }
                if (cursor < limit) {
                  break lab12;
                }
                cursor = v_7;
                break lab11;
              }
              cursor = v_8;
            }
            slice_from("TSU");
            break;
        }
      }
      int v_9 = cursor;
      {
        int c = cursor + 3;
        if (c > limit) {
          break lab5;
        }
        cursor = c;
      }
      I_x = cursor;
      cursor = v_9;
      int v_10 = cursor;
      lab13:
      {
        if (find_among(a_4) == 0) {
          cursor = v_10;
          break lab13;
        }
      }
      {
        int v_11 = cursor;
        lab14:
        {
          if (!(in_grouping(g_consonant, 1489, 1520))) {
            break lab14;
          }
          if (!(in_grouping(g_consonant, 1489, 1520))) {
            break lab14;
          }
          if (!(in_grouping(g_consonant, 1489, 1520))) {
            break lab14;
          }
          I_p1 = cursor;
          break lab5;
        }
        cursor = v_11;
      }
      if (!go_out_grouping(g_vowel, 1488, 1522)) {
        break lab5;
      }
      cursor++;
      if (!go_in_grouping(g_vowel, 1488, 1522)) {
        break lab5;
      }
      I_p1 = cursor;
      lab15:
      {
        if (I_p1 >= I_x) {
          break lab15;
        }
        I_p1 = I_x;
      }
    }
    cursor = v_4;
    limit_backward = cursor;
    cursor = limit;
    lab16:
    {
      int v_12 = limit - cursor;
      lab17:
      {
        ket = cursor;
        among_var = find_among_b(a_6);
        if (among_var == 0) {
          break lab17;
        }
        bra = cursor;
        switch (among_var) {
          case 1:
            if (I_p1 > cursor) {
              break lab17;
            }
            slice_del();
            break;
          case 2:
            if (I_p1 > cursor) {
              break lab17;
            }
            slice_from("\u05D9\u05E2");
            break;
          case 3:
            if (I_p1 > cursor) {
              break lab17;
            }
            slice_del();
            ket = cursor;
            among_var = find_among_b(a_5);
            if (among_var == 0) {
              break lab17;
            }
            bra = cursor;
            switch (among_var) {
              case 1:
                slice_from("\u05D2\u05F2");
                break;
              case 2:
                slice_from("\u05E0\u05E2\u05DE");
                break;
              case 3:
                slice_from("\u05DE\u05F2\u05D3");
                break;
              case 4:
                slice_from("\u05D1\u05F2\u05D8");
                break;
              case 5:
                slice_from("\u05D1\u05F2\u05E1");
                break;
              case 6:
                slice_from("\u05F0\u05F2\u05D6");
                break;
              case 7:
                slice_from("\u05D8\u05E8\u05F2\u05D1");
                break;
              case 8:
                slice_from("\u05DC\u05F2\u05D8");
                break;
              case 9:
                slice_from("\u05E7\u05DC\u05F2\u05D1");
                break;
              case 10:
                slice_from("\u05E8\u05F2\u05D1");
                break;
              case 11:
                slice_from("\u05E8\u05F2\u05E1");
                break;
              case 12:
                slice_from("\u05E9\u05F0\u05F2\u05D2");
                break;
              case 13:
                slice_from("\u05E9\u05DE\u05F2\u05E1");
                break;
              case 14:
                slice_from("\u05E9\u05E0\u05F2\u05D3");
                break;
              case 15:
                slice_from("\u05E9\u05E8\u05F2\u05D1");
                break;
              case 16:
                slice_from("\u05D1\u05D9\u05E0\u05D3");
                break;
              case 17:
                slice_from("\u05F0\u05D9\u05D8\u05E9");
                break;
              case 18:
                slice_from("\u05D6\u05D9\u05E0\u05D2");
                break;
              case 19:
                slice_from("\u05D8\u05E8\u05D9\u05E0\u05E7");
                break;
              case 20:
                slice_from("\u05E6\u05F0\u05D9\u05E0\u05D2");
                break;
              case 21:
                slice_from("\u05E9\u05DC\u05D9\u05E0\u05D2");
                break;
              case 22:
                slice_from("\u05D1\u05F2\u05D2");
                break;
              case 23:
                slice_from("\u05D4\u05F2\u05D1");
                break;
              case 24:
                slice_from("\u05E4\u05D0\u05E8\u05DC\u05D9\u05E8");
                break;
              case 25:
                slice_from("\u05E9\u05D8\u05F2");
                break;
              case 26:
                slice_from("\u05E9\u05F0\u05E2\u05E8");
                break;
            }
            break;
          case 4:
            lab18:
            {
              int v_13 = limit - cursor;
              lab19:
              {
                if (I_p1 > cursor) {
                  break lab19;
                }
                slice_del();
                break lab18;
              }
              cursor = limit - v_13;
              slice_from("\u05D8");
            }
            ket = cursor;
            if (!(eq_s_b("\u05D1\u05E8\u05D0\u05DB"))) {
              break lab17;
            }
            int v_14 = limit - cursor;
            lab20:
            {
              if (!(eq_s_b("\u05D2\u05E2"))) {
                cursor = limit - v_14;
                break lab20;
              }
            }
            bra = cursor;
            slice_from("\u05D1\u05E8\u05E2\u05E0\u05D2");
            break;
          case 5:
            slice_from("\u05D2\u05F2");
            break;
          case 6:
            slice_from("\u05E0\u05E2\u05DE");
            break;
          case 7:
            slice_from("\u05E9\u05E8\u05F2\u05D1");
            break;
          case 8:
            slice_from("\u05DE\u05F2\u05D3");
            break;
          case 9:
            slice_from("\u05D1\u05F2\u05D8");
            break;
          case 10:
            slice_from("\u05D1\u05F2\u05E1");
            break;
          case 11:
            slice_from("\u05F0\u05F2\u05D6");
            break;
          case 12:
            slice_from("\u05D8\u05E8\u05F2\u05D1");
            break;
          case 13:
            slice_from("\u05DC\u05F2\u05D8");
            break;
          case 14:
            slice_from("\u05E7\u05DC\u05F2\u05D1");
            break;
          case 15:
            slice_from("\u05E8\u05F2\u05D1");
            break;
          case 16:
            slice_from("\u05E8\u05F2\u05E1");
            break;
          case 17:
            slice_from("\u05E9\u05F0\u05F2\u05D2");
            break;
          case 18:
            slice_from("\u05E9\u05DE\u05F2\u05E1");
            break;
          case 19:
            slice_from("\u05E9\u05E0\u05F2\u05D3");
            break;
          case 20:
            slice_from("\u05D1\u05D9\u05E0\u05D3");
            break;
          case 21:
            slice_from("\u05F0\u05D9\u05D8\u05E9");
            break;
          case 22:
            slice_from("\u05D6\u05D9\u05E0\u05D2");
            break;
          case 23:
            slice_from("\u05D8\u05E8\u05D9\u05E0\u05E7");
            break;
          case 24:
            slice_from("\u05E6\u05F0\u05D9\u05E0\u05D2");
            break;
          case 25:
            slice_from("\u05E9\u05DC\u05D9\u05E0\u05D2");
            break;
          case 26:
            slice_from("\u05D1\u05F2\u05D2");
            break;
          case 27:
            slice_from("\u05D4\u05F2\u05D1");
            break;
          case 28:
            slice_from("\u05E4\u05D0\u05E8\u05DC\u05D9\u05E8");
            break;
          case 29:
            slice_from("\u05E9\u05D8\u05F2");
            break;
          case 30:
            slice_from("\u05E9\u05F0\u05E2\u05E8");
            break;
          case 31:
            slice_from("\u05D1\u05E8\u05E2\u05E0\u05D2");
            break;
          case 32:
            if (I_p1 > cursor) {
              break lab17;
            }
            slice_from("\u05D4");
            break;
          case 33:
            lab21:
            {
              int v_15 = limit - cursor;
              lab22:
              {
                lab23:
                {
                  lab24:
                  {
                    if (!(eq_s_b("\u05D2"))) {
                      break lab24;
                    }
                    break lab23;
                  }
                  if (!(eq_s_b("\u05E9"))) {
                    break lab22;
                  }
                }
                int v_16 = limit - cursor;
                lab25:
                {
                  if (I_p1 > (cursor + 3)) {
                    cursor = limit - v_16;
                    break lab25;
                  }
                  slice_from("\u05D9\u05E1");
                }
                break lab21;
              }
              cursor = limit - v_15;
              if (I_p1 > cursor) {
                break lab17;
              }
              slice_del();
            }
            break;
        }
      }
      cursor = limit - v_12;
      int v_17 = limit - cursor;
      lab26:
      {
        ket = cursor;
        among_var = find_among_b(a_7);
        if (among_var == 0) {
          break lab26;
        }
        bra = cursor;
        if (I_p1 > cursor) {
          break lab26;
        }
        switch (among_var) {
          case 1:
            if (!(in_grouping_b(g_consonant, 1489, 1520))) {
              break lab26;
            }
            break;
        }
        slice_del();
      }
      cursor = limit - v_17;
      int v_18 = limit - cursor;
      lab27:
      {
        ket = cursor;
        among_var = find_among_b(a_8);
        if (among_var == 0) {
          break lab27;
        }
        bra = cursor;
        switch (among_var) {
          case 1:
            if (I_p1 > cursor) {
              break lab27;
            }
            slice_del();
            break;
        }
      }
      cursor = limit - v_18;
      int v_19 = limit - cursor;
      lab28:
      {
        while (true) {
          int v_20 = limit - cursor;
          lab29:
          {
            golab30:
            while (true) {
              int v_21 = limit - cursor;
              lab31:
              {
                ket = cursor;
                lab32:
                {
                  lab33:
                  {
                    if (!(eq_s_b("GE"))) {
                      break lab33;
                    }
                    break lab32;
                  }
                  if (!(eq_s_b("TSU"))) {
                    break lab31;
                  }
                }
                bra = cursor;
                slice_del();
                cursor = limit - v_21;
                break golab30;
              }
              cursor = limit - v_21;
              if (cursor <= limit_backward) {
                break lab29;
              }
              cursor--;
            }
            continue;
          }
          cursor = limit - v_20;
          break;
        }
      }
      cursor = limit - v_19;
    }
    cursor = limit_backward;
    return true;
  }

  @Override
  public boolean equals(Object o) {
    return o instanceof YiddishStemmer;
  }

  @Override
  public int hashCode() {
    return YiddishStemmer.class.getName().hashCode();
  }
}
