// Generated from tamil.sbl by Snowball 3.2.1 - https://snowballstem.org/

package org.tartarus.snowball.ext;

import org.tartarus.snowball.Among;

/**
 * This class implements the stemming algorithm defined by a snowball script.
 *
 * <p>Generated from tamil.sbl by Snowball 3.2.1 - https://snowballstem.org/
 */
@SuppressWarnings("unused")
public class TamilStemmer extends org.tartarus.snowball.SnowballStemmer {

  private static final Among[] a_0 = {
    new Among("\u0BB5\u0BC1", -1, 3),
    new Among("\u0BB5\u0BC2", -1, 4),
    new Among("\u0BB5\u0BCA", -1, 2),
    new Among("\u0BB5\u0BCB", -1, 1)
  };

  private static final Among[] a_1 = {
    new Among("\u0B95", -1, -1),
    new Among("\u0B99", -1, -1),
    new Among("\u0B9A", -1, -1),
    new Among("\u0B9E", -1, -1),
    new Among("\u0BA4", -1, -1),
    new Among("\u0BA8", -1, -1),
    new Among("\u0BAA", -1, -1),
    new Among("\u0BAE", -1, -1),
    new Among("\u0BAF", -1, -1),
    new Among("\u0BB5", -1, -1)
  };

  private static final Among[] a_2 = {
    new Among("\u0BBF", -1, -1), new Among("\u0BC0", -1, -1), new Among("\u0BC8", -1, -1)
  };

  private static final Among[] a_3 = {
    new Among("\u0BBE", -1, -1),
    new Among("\u0BBF", -1, -1),
    new Among("\u0BC0", -1, -1),
    new Among("\u0BC1", -1, -1),
    new Among("\u0BC2", -1, -1),
    new Among("\u0BC6", -1, -1),
    new Among("\u0BC7", -1, -1),
    new Among("\u0BC8", -1, -1)
  };

  private static final Among[] a_4 = {
    new Among("", -1, 2), new Among("\u0BC8", 0, 1), new Among("\u0BCD", 0, 1)
  };

  private static final Among[] a_5 = {
    new Among("\u0BA8\u0BCD\u0BA4", -1, 1),
    new Among("\u0BAF", -1, 1),
    new Among("\u0BB5", -1, 1),
    new Among("\u0BA9\u0BC1", -1, 8),
    new Among("\u0BC1\u0B95\u0BCD", -1, 7),
    new Among("\u0BC1\u0B95\u0BCD\u0B95\u0BCD", -1, 7),
    new Among("\u0B9F\u0BCD\u0B95\u0BCD", -1, 3),
    new Among("\u0BB1\u0BCD\u0B95\u0BCD", -1, 4),
    new Among("\u0B99\u0BCD", -1, 9),
    new Among("\u0B9F\u0BCD\u0B9F\u0BCD", -1, 5),
    new Among("\u0BA4\u0BCD\u0BA4\u0BCD", -1, 6),
    new Among("\u0BA8\u0BCD\u0BA4\u0BCD", -1, 1),
    new Among("\u0BA8\u0BCD", -1, 1),
    new Among("\u0B9F\u0BCD\u0BAA\u0BCD", -1, 3),
    new Among("\u0BAF\u0BCD", -1, 2),
    new Among("\u0BA9\u0BCD\u0BB1\u0BCD", -1, 4),
    new Among("\u0BB5\u0BCD", -1, 1)
  };

  private static final Among[] a_6 = {
    new Among("\u0B95", -1, -1),
    new Among("\u0B9A", -1, -1),
    new Among("\u0B9F", -1, -1),
    new Among("\u0BA4", -1, -1),
    new Among("\u0BAA", -1, -1),
    new Among("\u0BB1", -1, -1)
  };

  private static final Among[] a_7 = {
    new Among("\u0B9E", -1, -1),
    new Among("\u0BA3", -1, -1),
    new Among("\u0BA8", -1, -1),
    new Among("\u0BA9", -1, -1),
    new Among("\u0BAE", -1, -1),
    new Among("\u0BAF", -1, -1),
    new Among("\u0BB0", -1, -1),
    new Among("\u0BB2", -1, -1),
    new Among("\u0BB3", -1, -1),
    new Among("\u0BB4", -1, -1),
    new Among("\u0BB5", -1, -1)
  };

  private static final Among[] a_8 = {
    new Among("\u0BBE", -1, -1),
    new Among("\u0BBF", -1, -1),
    new Among("\u0BC0", -1, -1),
    new Among("\u0BC1", -1, -1),
    new Among("\u0BC2", -1, -1),
    new Among("\u0BC6", -1, -1),
    new Among("\u0BC7", -1, -1),
    new Among("\u0BC8", -1, -1),
    new Among("\u0BCD", -1, -1)
  };

  private static final Among[] a_9 = {
    new Among("\u0B85", -1, -1), new Among("\u0B87", -1, -1), new Among("\u0B89", -1, -1)
  };

  private static final Among[] a_10 = {
    new Among("\u0B95\u0BB3\u0BCD", -1, 4),
    new Among("\u0BC1\u0B99\u0BCD\u0B95\u0BB3\u0BCD", 0, 1),
    new Among("\u0B9F\u0BCD\u0B95\u0BB3\u0BCD", 0, 3),
    new Among("\u0BB1\u0BCD\u0B95\u0BB3\u0BCD", 0, 2)
  };

  private static final Among[] a_11 = {
    new Among("\u0BBE", -1, -1), new Among("\u0BC7", -1, -1), new Among("\u0BCB", -1, -1)
  };

  private static final Among[] a_12 = {
    new Among("\u0BAA\u0BBF", -1, -1), new Among("\u0BB5\u0BBF", -1, -1)
  };

  private static final Among[] a_13 = {
    new Among("\u0BAA\u0B9F\u0BCD\u0B9F", -1, 3),
    new Among("\u0BAA\u0B9F\u0BCD\u0B9F\u0BA3", -1, 3),
    new Among("\u0BA4\u0BBE\u0BA9", -1, 3),
    new Among("\u0BAA\u0B9F\u0BBF\u0BA4\u0BBE\u0BA9", 2, 3),
    new Among("\u0BC6\u0BA9", -1, 1),
    new Among("\u0BBE\u0B95\u0BBF\u0BAF", -1, 1),
    new Among("\u0B95\u0BC1\u0BB0\u0BBF\u0BAF", -1, 3),
    new Among("\u0BC1\u0B9F\u0BC8\u0BAF", -1, 1),
    new Among("\u0BB2\u0BCD\u0BB2", -1, 2),
    new Among("\u0BC1\u0BB3\u0BCD\u0BB3", -1, 1),
    new Among("\u0BBE\u0B95\u0BBF", -1, 1),
    new Among("\u0BAA\u0B9F\u0BBF", -1, 3),
    new Among("\u0BBF\u0BA9\u0BCD\u0BB1\u0BBF", -1, 1),
    new Among("\u0BAA\u0BB1\u0BCD\u0BB1\u0BBF", -1, 3),
    new Among("\u0BAA\u0B9F\u0BC1", -1, 3),
    new Among("\u0BB5\u0BBF\u0B9F\u0BC1", -1, 3),
    new Among("\u0BAA\u0B9F\u0BCD\u0B9F\u0BC1", -1, 3),
    new Among("\u0BB5\u0BBF\u0B9F\u0BCD\u0B9F\u0BC1", -1, 3),
    new Among("\u0BAA\u0B9F\u0BCD\u0B9F\u0BA4\u0BC1", -1, 3),
    new Among("\u0BC6\u0BA9\u0BCD\u0BB1\u0BC1", -1, 1),
    new Among("\u0BC1\u0B9F\u0BC8", -1, 1),
    new Among("\u0BBF\u0BB2\u0BCD\u0BB2\u0BC8", -1, 1),
    new Among("\u0BC1\u0B9F\u0BA9\u0BCD", -1, 1),
    new Among("\u0BBF\u0B9F\u0BAE\u0BCD", -1, 1),
    new Among("\u0BC6\u0BB2\u0BCD\u0BB2\u0BBE\u0BAE\u0BCD", -1, 3),
    new Among("\u0BC6\u0BA9\u0BC1\u0BAE\u0BCD", -1, 1)
  };

  private static final Among[] a_14 = {
    new Among("\u0BB5\u0BBF\u0B9F", -1, 2),
    new Among("\u0BC0", -1, 7),
    new Among("\u0BCA\u0B9F\u0BC1", -1, 2),
    new Among("\u0BCB\u0B9F\u0BC1", -1, 2),
    new Among("\u0BA4\u0BC1", -1, 6),
    new Among("\u0BBF\u0BB0\u0BC1\u0BA8\u0BCD\u0BA4\u0BC1", 4, 2),
    new Among("\u0BBF\u0BA9\u0BCD\u0BB1\u0BC1", -1, 2),
    new Among("\u0BC1\u0B9F\u0BC8", -1, 2),
    new Among("\u0BA9\u0BC8", -1, 1),
    new Among("\u0B95\u0BA3\u0BCD", -1, 1),
    new Among("\u0BBF\u0BA9\u0BCD", -1, 3),
    new Among("\u0BAE\u0BC1\u0BA9\u0BCD", -1, 1),
    new Among("\u0BBF\u0B9F\u0BAE\u0BCD", -1, 4),
    new Among("\u0BBF\u0BB1\u0BCD", -1, 2),
    new Among("\u0BAE\u0BC7\u0BB1\u0BCD", -1, 1),
    new Among("\u0BB2\u0BCD", -1, 5),
    new Among("\u0BBE\u0BAE\u0BB2\u0BCD", 15, 2),
    new Among("\u0BBE\u0BB2\u0BCD", 15, 2),
    new Among("\u0BBF\u0BB2\u0BCD", 15, 2),
    new Among("\u0BAE\u0BC7\u0BB2\u0BCD", 15, 1),
    new Among("\u0BC1\u0BB3\u0BCD", -1, 2),
    new Among("\u0B95\u0BC0\u0BB4\u0BCD", -1, 1)
  };

  private static final Among[] a_15 = {
    new Among("", -1, -1),
    new Among("\u0B95", 0, 1),
    new Among("\u0BCD\u0B95", 1, -1),
    new Among("\u0B9A", 0, 1),
    new Among("\u0BCD\u0B9A", 3, -1),
    new Among("\u0B9F", 0, 1),
    new Among("\u0BCD\u0B9F", 5, -1),
    new Among("\u0BA4", 0, 1),
    new Among("\u0BCD\u0BA4", 7, -1),
    new Among("\u0BAA", 0, 1),
    new Among("\u0BCD\u0BAA", 9, -1),
    new Among("\u0BB1", 0, 1),
    new Among("\u0BCD\u0BB1", 11, -1)
  };

  private static final Among[] a_16 = {
    new Among("\u0B85", -1, -1),
    new Among("\u0B86", -1, -1),
    new Among("\u0B87", -1, -1),
    new Among("\u0B88", -1, -1),
    new Among("\u0B89", -1, -1),
    new Among("\u0B8A", -1, -1),
    new Among("\u0B8E", -1, -1),
    new Among("\u0B8F", -1, -1),
    new Among("\u0B90", -1, -1),
    new Among("\u0B92", -1, -1),
    new Among("\u0B93", -1, -1),
    new Among("\u0B94", -1, -1)
  };

  private static final Among[] a_17 = {
    new Among("\u0B95", -1, 1),
    new Among("\u0BA4", -1, 1),
    new Among("\u0BA9", -1, 1),
    new Among("\u0BAA", -1, 1),
    new Among("\u0BAF", -1, 1),
    new Among("\u0BBE", -1, 5),
    new Among("\u0B95\u0BC1", -1, 6),
    new Among("\u0BAA\u0B9F\u0BC1", -1, 1),
    new Among("\u0BA4\u0BC1", -1, 3),
    new Among("\u0BBF\u0BB1\u0BCD\u0BB1\u0BC1", -1, 1),
    new Among("\u0BA9\u0BC8", -1, 1),
    new Among("\u0BB5\u0BC8", -1, 1),
    new Among("\u0BA9\u0BA9\u0BCD", -1, 1),
    new Among("\u0BAA\u0BA9\u0BCD", -1, 1),
    new Among("\u0BB5\u0BA9\u0BCD", -1, 2),
    new Among("\u0BBE\u0BA9\u0BCD", -1, 4),
    new Among("\u0BA9\u0BBE\u0BA9\u0BCD", 15, 1),
    new Among("\u0BAE\u0BBF\u0BA9\u0BCD", -1, 1),
    new Among("\u0BA9\u0BC6\u0BA9\u0BCD", -1, 1),
    new Among("\u0BC7\u0BA9\u0BCD", -1, 5),
    new Among("\u0BA9\u0BAE\u0BCD", -1, 1),
    new Among("\u0BAA\u0BAE\u0BCD", -1, 1),
    new Among("\u0BBE\u0BAE\u0BCD", -1, 5),
    new Among("\u0B95\u0BC1\u0BAE\u0BCD", -1, 1),
    new Among("\u0B9F\u0BC1\u0BAE\u0BCD", -1, 5),
    new Among("\u0BA4\u0BC1\u0BAE\u0BCD", -1, 1),
    new Among("\u0BB1\u0BC1\u0BAE\u0BCD", -1, 1),
    new Among("\u0BC6\u0BAE\u0BCD", -1, 5),
    new Among("\u0BC7\u0BAE\u0BCD", -1, 5),
    new Among("\u0BCB\u0BAE\u0BCD", -1, 5),
    new Among("\u0BBE\u0BAF\u0BCD", -1, 5),
    new Among("\u0BA9\u0BB0\u0BCD", -1, 1),
    new Among("\u0BAA\u0BB0\u0BCD", -1, 1),
    new Among("\u0BC0\u0BAF\u0BB0\u0BCD", -1, 5),
    new Among("\u0BB5\u0BB0\u0BCD", -1, 1),
    new Among("\u0BBE\u0BB0\u0BCD", -1, 5),
    new Among("\u0BA9\u0BBE\u0BB0\u0BCD", 35, 1),
    new Among("\u0BAE\u0BBE\u0BB0\u0BCD", 35, 1),
    new Among("\u0B95\u0BCA\u0BA3\u0BCD\u0B9F\u0BBF\u0BB0\u0BCD", -1, 1),
    new Among("\u0BA9\u0BBF\u0BB0\u0BCD", -1, 5),
    new Among("\u0BC0\u0BB0\u0BCD", -1, 5),
    new Among("\u0BA9\u0BB3\u0BCD", -1, 1),
    new Among("\u0BAA\u0BB3\u0BCD", -1, 1),
    new Among("\u0BB5\u0BB3\u0BCD", -1, 1),
    new Among("\u0BBE\u0BB3\u0BCD", -1, 5),
    new Among("\u0BA9\u0BBE\u0BB3\u0BCD", 44, 1)
  };

  private static final Among[] a_18 = {
    new Among("\u0B95\u0BBF\u0BB1", -1, -1),
    new Among("\u0B95\u0BBF\u0BA9\u0BCD\u0BB1", -1, -1),
    new Among("\u0BBE\u0BA8\u0BBF\u0BA9\u0BCD\u0BB1", -1, -1),
    new Among("\u0B95\u0BBF\u0BB1\u0BCD", -1, -1),
    new Among("\u0B95\u0BBF\u0BA9\u0BCD\u0BB1\u0BCD", -1, -1),
    new Among("\u0BBE\u0BA8\u0BBF\u0BA9\u0BCD\u0BB1\u0BCD", -1, -1)
  };

  private boolean B_found_vetrumai_urupu;

  private boolean r_fix_va_start() {
    int among_var;
    bra = cursor;
    among_var = find_among(a_0);
    if (among_var == 0) {
      return false;
    }
    ket = cursor;
    switch (among_var) {
      case 1:
        slice_from("\u0B93");
        break;
      case 2:
        slice_from("\u0B92");
        break;
      case 3:
        slice_from("\u0B89");
        break;
      case 4:
        slice_from("\u0B8A");
        break;
    }
    return true;
  }

  private boolean r_fix_endings() {
    int v_1 = cursor;
    lab0:
    {
      while (true) {
        int v_2 = cursor;
        lab1:
        {
          if (!r_fix_ending()) {
            break lab1;
          }
          continue;
        }
        cursor = v_2;
        break;
      }
    }
    cursor = v_1;
    return true;
  }

  private boolean r_fix_ending() {
    int among_var;
    if (length < 4) {
      return false;
    }
    limit_backward = cursor;
    cursor = limit;
    lab0:
    {
      int v_1 = limit - cursor;
      lab1:
      {
        ket = cursor;
        among_var = find_among_b(a_5);
        if (among_var == 0) {
          break lab1;
        }
        bra = cursor;
        switch (among_var) {
          case 1:
            slice_del();
            break;
          case 2:
            int v_2 = limit - cursor;
            if (find_among_b(a_2) == 0) {
              break lab1;
            }
            cursor = limit - v_2;
            slice_del();
            break;
          case 3:
            slice_from("\u0BB3\u0BCD");
            break;
          case 4:
            slice_from("\u0BB2\u0BCD");
            break;
          case 5:
            slice_from("\u0B9F\u0BC1");
            break;
          case 6:
            if (!B_found_vetrumai_urupu) {
              break lab1;
            }
            lab2:
            {
              if (!(eq_s_b("\u0BC8"))) {
                break lab2;
              }
              break lab1;
            }
            slice_from("\u0BAE\u0BCD");
            break;
          case 7:
            slice_from("\u0BCD");
            break;
          case 8:
            {
              int v_3 = limit - cursor;
              lab3:
              {
                if (find_among_b(a_3) == 0) {
                  break lab3;
                }
                break lab1;
              }
              cursor = limit - v_3;
            }
            slice_del();
            break;
          case 9:
            among_var = find_among_b(a_4);
            switch (among_var) {
              case 1:
                slice_del();
                break;
              case 2:
                slice_from("\u0BAE\u0BCD");
                break;
            }
            break;
        }
        break lab0;
      }
      cursor = limit - v_1;
      ket = cursor;
      if (!(eq_s_b("\u0BCD"))) {
        return false;
      }
      lab4:
      {
        int v_4 = limit - cursor;
        lab5:
        {
          if (find_among_b(a_6) == 0) {
            break lab5;
          }
          int v_5 = limit - cursor;
          lab6:
          {
            if (!(eq_s_b("\u0BCD"))) {
              cursor = limit - v_5;
              break lab6;
            }
            if (find_among_b(a_6) == 0) {
              cursor = limit - v_5;
              break lab6;
            }
          }
          bra = cursor;
          slice_del();
          break lab4;
        }
        cursor = limit - v_4;
        lab7:
        {
          if (find_among_b(a_7) == 0) {
            break lab7;
          }
          bra = cursor;
          if (!(eq_s_b("\u0BCD"))) {
            break lab7;
          }
          slice_del();
          break lab4;
        }
        cursor = limit - v_4;
        int v_6 = limit - cursor;
        if (find_among_b(a_8) == 0) {
          return false;
        }
        cursor = limit - v_6;
        bra = cursor;
        slice_del();
      }
    }
    cursor = limit_backward;
    return true;
  }

  @Override
  public boolean stem() {
    int among_var;
    boolean B_found_a_match;
    B_found_vetrumai_urupu = false;
    int v_1 = cursor;
    r_fix_ending();
    cursor = v_1;
    if (length < 5) {
      return false;
    }
    int v_2 = cursor;
    lab0:
    {
      bra = cursor;
      if (!(eq_s("\u0B8E"))) {
        break lab0;
      }
      if (find_among(a_1) == 0) {
        break lab0;
      }
      if (!(eq_s("\u0BCD"))) {
        break lab0;
      }
      ket = cursor;
      slice_del();
      int v_3 = cursor;
      r_fix_va_start();
      cursor = v_3;
    }
    cursor = v_2;
    int v_4 = cursor;
    lab1:
    {
      bra = cursor;
      if (find_among(a_9) == 0) {
        break lab1;
      }
      if (find_among(a_1) == 0) {
        break lab1;
      }
      if (!(eq_s("\u0BCD"))) {
        break lab1;
      }
      ket = cursor;
      slice_del();
      int v_5 = cursor;
      r_fix_va_start();
      cursor = v_5;
    }
    cursor = v_4;
    lab2:
    {
      if (length < 5) {
        break lab2;
      }
      limit_backward = cursor;
      cursor = limit;
      int v_6 = limit - cursor;
      lab3:
      {
        ket = cursor;
        if (find_among_b(a_11) == 0) {
          break lab3;
        }
        bra = cursor;
        slice_from("\u0BCD");
      }
      cursor = limit - v_6;
      cursor = limit_backward;
      r_fix_endings();
    }
    int v_7 = cursor;
    lab4:
    {
      if (length < 5) {
        break lab4;
      }
      limit_backward = cursor;
      cursor = limit;
      ket = cursor;
      if (!(eq_s_b("\u0BC1\u0BAE\u0BCD"))) {
        break lab4;
      }
      bra = cursor;
      slice_from("\u0BCD");
      cursor = limit_backward;
      int v_8 = cursor;
      r_fix_ending();
      cursor = v_8;
    }
    cursor = v_7;
    int v_9 = cursor;
    lab5:
    {
      if (length < 5) {
        break lab5;
      }
      limit_backward = cursor;
      cursor = limit;
      ket = cursor;
      among_var = find_among_b(a_13);
      if (among_var == 0) {
        break lab5;
      }
      bra = cursor;
      switch (among_var) {
        case 1:
          slice_from("\u0BCD");
          break;
        case 2:
          {
            int v_10 = limit - cursor;
            lab6:
            {
              if (find_among_b(a_3) == 0) {
                break lab6;
              }
              break lab5;
            }
            cursor = limit - v_10;
          }
          slice_from("\u0BCD");
          break;
        case 3:
          slice_del();
          break;
      }
      cursor = limit_backward;
      r_fix_endings();
    }
    cursor = v_9;
    int v_11 = cursor;
    lab7:
    {
      B_found_vetrumai_urupu = false;
      if (length < 5) {
        break lab7;
      }
      limit_backward = cursor;
      cursor = limit;
      lab8:
      {
        int v_12 = limit - cursor;
        lab9:
        {
          int v_13 = limit - cursor;
          ket = cursor;
          among_var = find_among_b(a_14);
          if (among_var == 0) {
            break lab9;
          }
          bra = cursor;
          switch (among_var) {
            case 1:
              slice_del();
              break;
            case 2:
              slice_from("\u0BCD");
              break;
            case 3:
              lab10:
              {
                if (!(eq_s_b("\u0BAE"))) {
                  break lab10;
                }
                break lab9;
              }
              slice_from("\u0BCD");
              break;
            case 4:
              if (length < 7) {
                break lab9;
              }
              slice_from("\u0BCD");
              break;
            case 5:
              {
                int v_14 = limit - cursor;
                lab11:
                {
                  if (find_among_b(a_3) == 0) {
                    break lab11;
                  }
                  break lab9;
                }
                cursor = limit - v_14;
              }
              slice_from("\u0BCD");
              break;
            case 6:
              {
                int v_15 = limit - cursor;
                lab12:
                {
                  if (find_among_b(a_3) == 0) {
                    break lab12;
                  }
                  break lab9;
                }
                cursor = limit - v_15;
              }
              slice_del();
              break;
            case 7:
              slice_from("\u0BBF");
              break;
          }
          cursor = limit - v_13;
          break lab8;
        }
        cursor = limit - v_12;
        int v_16 = limit - cursor;
        ket = cursor;
        if (!(eq_s_b("\u0BC8"))) {
          break lab7;
        }
        bra = cursor;
        among_var = find_among_b(a_15);
        switch (among_var) {
          case 1:
            break lab7;
        }
        slice_from("\u0BCD");
        cursor = limit - v_16;
      }
      B_found_vetrumai_urupu = true;
      int v_17 = limit - cursor;
      lab13:
      {
        ket = cursor;
        if (!(eq_s_b("\u0BBF\u0BA9\u0BCD"))) {
          break lab13;
        }
        bra = cursor;
        slice_from("\u0BCD");
      }
      cursor = limit - v_17;
      cursor = limit_backward;
      r_fix_endings();
    }
    cursor = v_11;
    int v_18 = cursor;
    lab14:
    {
      limit_backward = cursor;
      cursor = limit;
      ket = cursor;
      among_var = find_among_b(a_10);
      if (among_var == 0) {
        break lab14;
      }
      bra = cursor;
      switch (among_var) {
        case 1:
          lab15:
          {
            int v_19 = limit - cursor;
            lab16:
            {
              if (find_among_b(a_6) == 0) {
                break lab16;
              }
              slice_from("\u0BC1\u0B99\u0BCD");
              break lab15;
            }
            cursor = limit - v_19;
            slice_from("\u0BCD");
          }
          break;
        case 2:
          slice_from("\u0BB2\u0BCD");
          break;
        case 3:
          slice_from("\u0BB3\u0BCD");
          break;
        case 4:
          slice_del();
          break;
      }
      cursor = limit_backward;
    }
    cursor = v_18;
    int v_20 = cursor;
    lab17:
    {
      if (length < 5) {
        break lab17;
      }
      limit_backward = cursor;
      cursor = limit;
      ket = cursor;
      if (find_among_b(a_12) == 0) {
        break lab17;
      }
      bra = cursor;
      slice_del();
      cursor = limit_backward;
    }
    cursor = v_20;
    int v_21 = cursor;
    lab18:
    {
      while (true) {
        int v_22 = cursor;
        lab19:
        {
          B_found_a_match = false;
          if (length < 5) {
            break lab19;
          }
          limit_backward = cursor;
          cursor = limit;
          int v_23 = limit - cursor;
          lab20:
          {
            int v_24 = limit - cursor;
            ket = cursor;
            among_var = find_among_b(a_17);
            if (among_var == 0) {
              break lab20;
            }
            bra = cursor;
            switch (among_var) {
              case 1:
                slice_del();
                break;
              case 2:
                {
                  int v_25 = limit - cursor;
                  lab21:
                  {
                    if (find_among_b(a_16) == 0) {
                      break lab21;
                    }
                    break lab20;
                  }
                  cursor = limit - v_25;
                }
                slice_del();
                break;
              case 3:
                {
                  int v_26 = limit - cursor;
                  lab22:
                  {
                    if (find_among_b(a_3) == 0) {
                      break lab22;
                    }
                    break lab20;
                  }
                  cursor = limit - v_26;
                }
                slice_del();
                break;
              case 4:
                lab23:
                {
                  if (!(eq_s_b("\u0B9A"))) {
                    break lab23;
                  }
                  break lab20;
                }
                slice_from("\u0BCD");
                break;
              case 5:
                slice_from("\u0BCD");
                break;
              case 6:
                int v_27 = limit - cursor;
                if (!(eq_s_b("\u0BCD"))) {
                  break lab20;
                }
                cursor = limit - v_27;
                slice_del();
                break;
            }
            B_found_a_match = true;
            cursor = limit - v_24;
          }
          cursor = limit - v_23;
          int v_28 = limit - cursor;
          lab24:
          {
            ket = cursor;
            if (find_among_b(a_18) == 0) {
              break lab24;
            }
            bra = cursor;
            slice_del();
            B_found_a_match = true;
          }
          cursor = limit - v_28;
          cursor = limit_backward;
          r_fix_endings();
          if (!B_found_a_match) {
            break lab19;
          }
          continue;
        }
        cursor = v_22;
        break;
      }
    }
    cursor = v_21;
    return true;
  }

  @Override
  public boolean equals(Object o) {
    return o instanceof TamilStemmer;
  }

  @Override
  public int hashCode() {
    return TamilStemmer.class.getName().hashCode();
  }
}
